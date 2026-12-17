package com.byeolnaerim.prp.core;

import static org.junit.jupiter.api.Assertions.*;

import java.util.List;
import org.junit.jupiter.api.Test;

class CapabilitySetTest {
    @Test void preservesNegotiationOrderAcrossWelcomeEncodings() {
        var descriptors = PrpRuntime.builder().build().capabilities();
        List<NegotiatedCapability> negotiated = descriptors.stream()
            .map(c -> new NegotiatedCapability(c.id(), 1, c, c)).toList();
        for (var order : List.of(negotiated, negotiated.reversed())) {
            var set = new CapabilitySet(order);
            assertEquals(order, set.toList());
            var iterator = set.iterator();
            assertEquals(order.getFirst(), iterator.next());
            assertThrows(UnsupportedOperationException.class, iterator::remove);
        }
    }
}
