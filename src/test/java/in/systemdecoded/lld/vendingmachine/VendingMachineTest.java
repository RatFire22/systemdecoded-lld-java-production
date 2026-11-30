package in.systemdecoded.lld.vendingmachine;

import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class VendingMachineTest {

    @Test
    void stateTransitionsChangeBacktrackingAndCancelRefundWorkEndToEnd() {
        Product cola = new Product("P1", "Cola", 65);
        Inventory inventory = new Inventory(List.of(new Slot("A1", cola, 2)));
        // Vault has 3 dimes (no quarters) so 30 cents change must use 3x DIME
        CashBox cashBox = new CashBox(Map.of(CoinType.DIME, 3, CoinType.NICKEL, 1));
        VendingMachine vm = new VendingMachine(inventory, cashBox);

        vm.insertCoin(CoinType.QUARTER);
        vm.insertCoin(CoinType.QUARTER);
        Map<CoinType, Integer> refunded = vm.cancel();
        assertEquals(2, refunded.get(CoinType.QUARTER));
        assertEquals(0, vm.getBalanceCents());

        vm.insertCoin(CoinType.DOLLAR);
        DispenseResult res = vm.selectProduct("A1");
        assertEquals("Cola", res.product().name());
        // 100 - 65 = 35 cents -> 3 DIMEs + 1 NICKEL
        assertEquals(3, res.changeCoins().get(CoinType.DIME));
        assertEquals(1, res.changeCoins().get(CoinType.NICKEL));

        // Second purchase when vault has 0 dimes/nickels -> fails cleanly without eating stock
        vm.insertCoin(CoinType.DOLLAR);
        assertThrows(DispenseFailedException.class, () -> vm.selectProduct("A1"));
        assertTrue(inventory.getSlot("A1").isAvailable());
    }
}
