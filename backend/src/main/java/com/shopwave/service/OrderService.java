package com.shopwave.service;

import com.shopwave.domain.*;
import com.shopwave.domain.Order.OrderStatus;
import com.shopwave.dto.OrderDto;
import com.shopwave.dto.OrderDto.OrderItemDto;
import com.shopwave.dto.PlaceOrderRequest;
import com.shopwave.exception.InvalidOrderStateException;
import com.shopwave.exception.NotFoundException;
import com.shopwave.exception.OperationTimeoutException;
import com.shopwave.repository.CustomerRepository;
import com.shopwave.repository.OrderRepository;
import com.shopwave.repository.ProductRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ThreadLocalRandom;
import java.util.UUID;

/**
 * OrderService — sipariş iş akışının kalbi.
 *
 * ┌─────────────────────────────────────────────────────────────────┐
 * │  Monolith'te placeOrder() tek bir @Transactional içinde:        │
 * │    1. Müşteri doğrulanır                                        │
 * │    2. Her ürün için stok rezerve edilir  (InventoryService)     │
 * │    3. Order + OrderItem'lar kaydedilir                          │
 * │    4. Audit log yazılır                                         │
 * │  → Herhangi bir adım başarısız olursa HEPSİ rollback olur.     │
 * │  → Bu "free atomicity" dağıtık mimaride KAYBOLUR.              │
 * └─────────────────────────────────────────────────────────────────┘
 *
 * LAB NOTU (Servis Ayrımı):
 *   InventoryService ayrı process'e taşındığında adım 2 HTTP çağrısı olur.
 *   HTTP başarılı ama DB commit başarısız olursa stok rezerve ama sipariş yok.
 *   HTTP başarısız ama timeout belirsiz olursa stok rezerve mi değil mi bilinmez.
 *   Çözüm: Saga Pattern (choreography veya orchestration).
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class OrderService {

    private final OrderRepository    orderRepository;
    private final CustomerRepository customerRepository;
    private final ProductRepository  productRepository;
    private final InventoryService   inventoryService;
    private final AuditService       auditService;
    @Value("${shopwave.chaos.delay.enabled:false}")
    private boolean chaosDelayEnabled;
    @Value("${shopwave.chaos.delay.fixed-ms:0}")
    private long chaosDelayFixedMs;
    @Value("${shopwave.chaos.delay.jitter-ms:0}")
    private long chaosDelayJitterMs;
    @Value("${shopwave.timeout.stock-reservation-ms:2000}")
    private long stockReservationTimeoutMs;
    @Value("${shopwave.timeout.order-placement-ms:5000}")
    private long orderPlacementDeadlineMs;
    @Value("${shopwave.idempotency.enabled:false}")
    private boolean idempotencyEnabled;
    @Value("${shopwave.idempotency.ttl-seconds:300}")
    private long idempotencyTtlSeconds;

    private final Map<String, IdempotencyEntry> idempotencyCache = new ConcurrentHashMap<>();
    private final Map<String, Object> idempotencyLocks = new ConcurrentHashMap<>();

    // ─── Queries ──────────────────────────────────────────────

    @Transactional(readOnly = true)
    public OrderDto getById(Long id) {
        Order order = orderRepository.findByIdWithItems(id)
                .orElseThrow(() -> new NotFoundException("Order not found: " + id));
        return toDto(order);
    }

    @Transactional(readOnly = true)
    public OrderDto getByRef(String ref) {
        Order order = orderRepository.findByOrderRef(ref)
                .orElseThrow(() -> new NotFoundException("Order not found: " + ref));
        return toDto(order);
    }

    @Transactional(readOnly = true)
    public List<OrderDto> getByCustomer(Long customerId) {
        return orderRepository.findByCustomerIdOrderByCreatedAtDesc(customerId)
                .stream().map(this::toDto).toList();
    }

    // ─── Commands ─────────────────────────────────────────────

    /**
     * Sipariş ver.
     *
     * Tüm işlemler tek @Transactional boundary içinde.
     * Stok rezervasyonu ve sipariş kaydı atomik — ya hepsi, ya hiçbiri.
     */
    @Transactional
    public OrderDto placeOrder(PlaceOrderRequest req, String idempotencyKey) {
        if (!idempotencyEnabled) {
            return placeOrderInternal(req);
        }
        if (idempotencyKey == null || idempotencyKey.isBlank()) {
            throw new IllegalArgumentException("X-Idempotency-Key header is required when idempotency is enabled");
        }

        evictExpiredIdempotencyEntries();
        IdempotencyEntry cached = idempotencyCache.get(idempotencyKey);
        if (cached != null && !cached.isExpired()) {
            log.info("Idempotency hit key={}", idempotencyKey);
            return cached.response();
        }

        Object keyLock = idempotencyLocks.computeIfAbsent(idempotencyKey, k -> new Object());
        synchronized (keyLock) {
            try {
                IdempotencyEntry secondCheck = idempotencyCache.get(idempotencyKey);
                if (secondCheck != null && !secondCheck.isExpired()) {
                    log.info("Idempotency hit key={} (after lock)", idempotencyKey);
                    return secondCheck.response();
                }

                OrderDto created = placeOrderInternal(req);
                long ttlMs = Math.max(0, idempotencyTtlSeconds * 1000L);
                idempotencyCache.put(idempotencyKey, new IdempotencyEntry(
                        created,
                        System.currentTimeMillis() + ttlMs
                ));
                return created;
            } finally {
                idempotencyLocks.remove(idempotencyKey, keyLock);
            }
        }
    }

    public OrderDto placeOrder(PlaceOrderRequest req) {
        return placeOrder(req, null);
    }

    private OrderDto placeOrderInternal(PlaceOrderRequest req) {
        // TODO LAB-2: Chaos delay — yapay gecikme enjekte et
        long orderStartedNs = System.nanoTime();
        applyChaosDelayIfEnabled("placeOrder");
        checkDeadline("placeOrder", orderStartedNs, orderPlacementDeadlineMs);

        Customer customer = customerRepository.findById(req.getCustomerId())
                .orElseThrow(() -> new NotFoundException("Customer not found: " + req.getCustomerId()));

        Order order = Order.builder()
                .orderRef(generateOrderRef())
                .customer(customer)
                .status(OrderStatus.PENDING)
                .shippingAddress(req.getShippingAddress())
                .items(new ArrayList<>())
                .build();

        // Her sipariş kalemi için: ürünü bul, stok rezerve et, item ekle
        for (PlaceOrderRequest.OrderItemRequest itemReq : req.getItems()) {
            checkDeadline("placeOrder", orderStartedNs, orderPlacementDeadlineMs);
            Product product = productRepository.findByIdWithLock(itemReq.getProductId())
                    .orElseThrow(() -> new NotFoundException("Product not found: " + itemReq.getProductId()));

            if (!product.isActive()) {
                throw new IllegalArgumentException("Product is not active: " + product.getSku());
            }

            // InventoryService.reserve() bu transaction'a katılır.
            // Dağıtık mimaride bu satır HTTP çağrısına dönüşecek → atomiklik bozulacak.
            long reserveStartedNs = System.nanoTime();
            inventoryService.reserve(product.getId(), itemReq.getQuantity());
            checkTimeout("reserveStock", reserveStartedNs, stockReservationTimeoutMs);
            checkDeadline("placeOrder", orderStartedNs, orderPlacementDeadlineMs);

            OrderItem item = OrderItem.builder()
                    .order(order)
                    .product(product)
                    .quantity(itemReq.getQuantity())
                    .unitPrice(product.getPrice())
                    .build();
            order.getItems().add(item);
        }

        order.recalculateTotal();
        orderRepository.save(order);

        auditService.log("ORDER_PLACED", "Order", order.getId(),
                "ref=" + order.getOrderRef() + " total=" + order.getTotalAmount()
                + " items=" + order.getItems().size());

        log.info("Order placed ref={} customerId={} total={}",
                order.getOrderRef(), customer.getId(), order.getTotalAmount());

        return toDto(order);
    }

    private void evictExpiredIdempotencyEntries() {
        idempotencyCache.entrySet().removeIf(entry -> entry.getValue().isExpired());
    }

    private void checkTimeout(String operationName, long startedNs, long timeoutMs) {
        if (timeoutMs <= 0) {
            return;
        }
        long elapsedMs = elapsedMs(startedNs);
        if (elapsedMs > timeoutMs) {
            throw new OperationTimeoutException(
                    "Operation timed out: %s exceeded %d ms (elapsed=%d ms)"
                            .formatted(operationName, timeoutMs, elapsedMs));
        }
    }

    private void checkDeadline(String operationName, long startedNs, long deadlineMs) {
        if (deadlineMs <= 0) {
            return;
        }
        long elapsedMs = elapsedMs(startedNs);
        if (elapsedMs > deadlineMs) {
            throw new OperationTimeoutException(
                    "Deadline exceeded: %s exceeded %d ms (elapsed=%d ms)"
                            .formatted(operationName, deadlineMs, elapsedMs));
        }
    }

    private long elapsedMs(long startedNs) {
        return (System.nanoTime() - startedNs) / 1_000_000L;
    }

    private record IdempotencyEntry(OrderDto response, long expiresAtEpochMs) {
        private boolean isExpired() {
            return System.currentTimeMillis() > expiresAtEpochMs;
        }
    }

    private void applyChaosDelayIfEnabled(String operationName) {
        if (!chaosDelayEnabled) {
            return;
        }

        long jitter = chaosDelayJitterMs <= 0
                ? 0
                : ThreadLocalRandom.current().nextLong(chaosDelayJitterMs + 1);
        long totalDelayMs = Math.max(0, chaosDelayFixedMs + jitter);
        if (totalDelayMs == 0) {
            return;
        }

        log.info("Chaos delay applied operation={} delayMs={} (fixed={} jitter={})",
                operationName, totalDelayMs, chaosDelayFixedMs, jitter);
        try {
            Thread.sleep(totalDelayMs);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while applying chaos delay", ex);
        }
    }

    /** Siparişi onayla (ödeme alındı). */
    @Transactional
    public OrderDto confirm(Long id) {
        Order order = getOrderForUpdate(id);
        requireStatus(order, OrderStatus.PENDING);
        order.setStatus(OrderStatus.CONFIRMED);
        orderRepository.save(order);
        auditService.log("ORDER_CONFIRMED", "Order", id, "ref=" + order.getOrderRef());
        return toDto(order);
    }

    /** Siparişi kargoya ver. */
    @Transactional
    public OrderDto ship(Long id) {
        Order order = getOrderForUpdate(id);
        requireStatus(order, OrderStatus.CONFIRMED);
        order.setStatus(OrderStatus.SHIPPED);
        orderRepository.save(order);
        auditService.log("ORDER_SHIPPED", "Order", id, null);
        return toDto(order);
    }

    /** Siparişi teslim edildi olarak işaretle — fiziksel stok düşülür. */
    @Transactional
    public OrderDto deliver(Long id) {
        Order order = getOrderForUpdate(id);
        requireStatus(order, OrderStatus.SHIPPED);
        order.setStatus(OrderStatus.DELIVERED);
        orderRepository.save(order);

        // Fiziksel stoktan düş
        for (OrderItem item : order.getItems()) {
            inventoryService.deduct(item.getProduct().getId(), item.getQuantity());
        }

        auditService.log("ORDER_DELIVERED", "Order", id, null);
        return toDto(order);
    }

    /** Siparişi iptal et — rezerve edilen stok serbest bırakılır. */
    @Transactional
    public OrderDto cancel(Long id) {
        Order order = getOrderForUpdate(id);
        if (order.getStatus() == OrderStatus.SHIPPED || order.getStatus() == OrderStatus.DELIVERED) {
            throw new InvalidOrderStateException("Cannot cancel order in status: " + order.getStatus());
        }

        order.setStatus(OrderStatus.CANCELLED);
        orderRepository.save(order);

        // Rezervasyonu geri bırak
        for (OrderItem item : order.getItems()) {
            inventoryService.release(item.getProduct().getId(), item.getQuantity());
        }

        auditService.log("ORDER_CANCELLED", "Order", id, null);
        log.info("Order cancelled ref={}", order.getOrderRef());
        return toDto(order);
    }

    // ─── Helpers ──────────────────────────────────────────────

    private Order getOrderForUpdate(Long id) {
        return orderRepository.findByIdWithItems(id)
                .orElseThrow(() -> new NotFoundException("Order not found: " + id));
    }

    private void requireStatus(Order order, OrderStatus expected) {
        if (order.getStatus() != expected) {
            throw new InvalidOrderStateException(
                "Expected status %s but was %s".formatted(expected, order.getStatus()));
        }
    }

    private String generateOrderRef() {
        return "ORD-" + UUID.randomUUID().toString().substring(0, 8).toUpperCase();
    }

    OrderDto toDto(Order o) {
        List<OrderItemDto> items = o.getItems() == null ? List.of() :
            o.getItems().stream().map(i -> OrderItemDto.builder()
                .productId(i.getProduct().getId())
                .sku(i.getProduct().getSku())
                .productName(i.getProduct().getName())
                .quantity(i.getQuantity())
                .unitPrice(i.getUnitPrice())
                .lineTotal(i.lineTotal())
                .build()).toList();

        return OrderDto.builder()
                .id(o.getId())
                .orderRef(o.getOrderRef())
                .customerId(o.getCustomer().getId())
                .customerName(o.getCustomer().getFullName())
                .status(o.getStatus())
                .totalAmount(o.getTotalAmount())
                .shippingAddress(o.getShippingAddress())
                .items(items)
                .createdAt(o.getCreatedAt())
                .updatedAt(o.getUpdatedAt())
                .build();
    }
}
