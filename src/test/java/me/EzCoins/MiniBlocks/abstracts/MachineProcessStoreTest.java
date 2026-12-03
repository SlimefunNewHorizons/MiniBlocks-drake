package me.EzCoins.MiniBlocks.abstracts;

import me.mrCookieSlime.Slimefun.Objects.SlimefunItem.abstractItems.MachineRecipe;
import org.bukkit.Location;
import org.bukkit.Material;
import org.bukkit.inventory.ItemStack;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.logging.Logger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class MachineProcessStoreTest {

    private InMemoryStorage storage;
    private MachineProcessStore store;
    private Location loc;

    @BeforeEach
    void setUp() {
        storage = new InMemoryStorage();
        store = new MachineProcessStore(storage, simpleCodec(), Logger.getLogger("MachineProcessStoreTest"));
        loc = new Location(null, 12, 64, -34);
    }

    @Test
    void persistsProgressAndRestoresAfterRestart() {
        MachineRecipe recipe = recipe(4, item(Material.DIAMOND_BLOCK, 1), item(Material.PLAYER_HEAD, 1));
        MachineProcessStore.ActiveOperation started = store.start(loc, recipe, recipe.getInput());
        assertEquals(4, started.getRemainingTicks());
        assertEquals(4, started.getTotalTicks());

        store.updateRemaining(loc, started, 2);
        assertNotNull(storage.get(loc, MachineProcessStore.STATE_KEY));

        // Simulate server restart by clearing in-memory cache
        store.clearCache();

        MachineProcessStore.ActiveOperation restored = store.getOrLoad(loc);
        assertNotNull(restored);
        assertEquals(2, restored.getRemainingTicks());
        assertEquals(4, restored.getTotalTicks());
        assertEquals(1, restored.getConsumedInputs().length);
        assertEquals(Material.DIAMOND_BLOCK, restored.getConsumedInputs()[0].getType());
        assertEquals(1, restored.getOutputs().length);
        assertEquals(Material.PLAYER_HEAD, restored.getOutputs()[0].getType());
    }

    @Test
    void refundsConsumedInputsOnBreakAndClearsStorage() {
        MachineRecipe recipe = recipe(3, item(Material.EMERALD_BLOCK, 2), item(Material.PLAYER_HEAD, 2));
        store.start(loc, recipe, recipe.getInput());

        MachineProcessStore.ActiveOperation claimed = store.claimForBreak(loc);
        assertNotNull(claimed);
        assertEquals(1, claimed.getConsumedInputs().length);
        assertEquals(Material.EMERALD_BLOCK, claimed.getConsumedInputs()[0].getType());
        assertEquals(2, claimed.getConsumedInputs()[0].getAmount());

        assertNull(storage.get(loc, MachineProcessStore.STATE_KEY));
        assertNull(store.getOrLoad(loc));
        assertNull(store.claimForBreak(loc));
    }

    @Test
    void refundsPersistedOperationOnBreakBeforeFirstTickAfterRestart() {
        MachineRecipe recipe = recipe(5, item(Material.GOLD_BLOCK, 1), item(Material.PLAYER_HEAD, 1));
        store.start(loc, recipe, recipe.getInput());
        store.clearCache();

        MachineProcessStore.ActiveOperation claimed = store.claimForBreak(loc);
        assertNotNull(claimed);
        assertEquals(Material.GOLD_BLOCK, claimed.getConsumedInputs()[0].getType());
        assertNull(storage.get(loc, MachineProcessStore.STATE_KEY));
    }

    @Test
    void completePreventsBreakRefundAndViceVersa() {
        MachineRecipe recipe = recipe(1, item(Material.IRON_BLOCK, 1), item(Material.PLAYER_HEAD, 1));
        MachineProcessStore.ActiveOperation op = store.start(loc, recipe, recipe.getInput());

        assertTrue(store.complete(loc, op));
        assertFalse(store.complete(loc, op));
        assertNull(store.claimForBreak(loc));
        assertNull(storage.get(loc, MachineProcessStore.STATE_KEY));

        MachineProcessStore.ActiveOperation op2 = store.start(loc, recipe, recipe.getInput());
        assertNotNull(store.claimForBreak(loc));
        assertFalse(store.complete(loc, op2));
    }

    @Test
    void concurrentCompleteAndBreakOnlyOneWinner() throws Exception {
        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            for (int i = 0; i < 50; i++) {
                Location blockLoc = new Location(null, i, 70, i);
                MachineRecipe recipe = recipe(1, item(Material.COPPER_BLOCK, 1), item(Material.PLAYER_HEAD, 1));
                MachineProcessStore.ActiveOperation op = store.start(blockLoc, recipe, recipe.getInput());

                CountDownLatch ready = new CountDownLatch(2);
                CountDownLatch go = new CountDownLatch(1);
                AtomicInteger winners = new AtomicInteger();

                Callable<Boolean> completeTask = () -> {
                    ready.countDown();
                    go.await(5, TimeUnit.SECONDS);
                    boolean won = store.complete(blockLoc, op);
                    if (won) {
                        winners.incrementAndGet();
                    }
                    return won;
                };
                Callable<Boolean> breakTask = () -> {
                    ready.countDown();
                    go.await(5, TimeUnit.SECONDS);
                    boolean won = store.claimForBreak(blockLoc) != null;
                    if (won) {
                        winners.incrementAndGet();
                    }
                    return won;
                };

                Future<Boolean> f1 = pool.submit(completeTask);
                Future<Boolean> f2 = pool.submit(breakTask);
                assertTrue(ready.await(5, TimeUnit.SECONDS));
                go.countDown();

                assertTrue(f1.get(5, TimeUnit.SECONDS) ^ f2.get(5, TimeUnit.SECONDS));
                assertEquals(1, winners.get());
                assertNull(storage.get(blockLoc, MachineProcessStore.STATE_KEY));
            }
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    void corruptStoragePayloadIsIgnoredNonDestructively() {
        String corrupt = "v1:not-a-number:bad:$$$:###";
        storage.set(loc, MachineProcessStore.STATE_KEY, corrupt);

        assertNull(store.getOrLoad(loc));
        // Raw BlockStorage value is preserved until explicit break/overwrite
        assertEquals(corrupt, storage.get(loc, MachineProcessStore.STATE_KEY));
        // Second lookup hits corrupt cache without crashing
        assertNull(store.getOrLoad(loc));
    }

    @Test
    void zeroRemainingTicksPersistsWhileWaitingForOutputSpace() {
        MachineRecipe recipe = recipe(2, item(Material.REDSTONE_BLOCK, 1), item(Material.PLAYER_HEAD, 1));
        MachineProcessStore.ActiveOperation op = store.start(loc, recipe, recipe.getInput());
        store.updateRemaining(loc, op, 0);
        store.clearCache();

        MachineProcessStore.ActiveOperation restored = store.getOrLoad(loc);
        assertNotNull(restored);
        assertEquals(0, restored.getRemainingTicks());
        assertTrue(store.complete(loc, restored));
        assertNull(storage.get(loc, MachineProcessStore.STATE_KEY));
    }

    private static ItemStack item(Material material, int amount) {
        return new TestItemStack(material, amount);
    }

    private static final class TestItemStack extends ItemStack {
        private final Material material;
        private int count;

        TestItemStack(Material material, int count) {
            super();
            this.material = material;
            this.count = count;
        }

        @Override
        @Nonnull
        public Material getType() {
            return material;
        }

        @Override
        public int getAmount() {
            return count;
        }

        @Override
        public void setAmount(int amount) {
            this.count = amount;
        }

        @Override
        @Nonnull
        public ItemStack clone() {
            return new TestItemStack(material, count);
        }
    }

    private static MachineRecipe recipe(int ticks, ItemStack input, ItemStack output) {
        MachineRecipe r = new MachineRecipe(0, new ItemStack[] {input}, new ItemStack[] {output});
        r.setTicks(ticks);
        return r;
    }

    private static final class InMemoryStorage implements MachineProcessStore.StorageAdapter {
        private final Map<String, String> data = new ConcurrentHashMap<>();

        private String k(Location loc, String key) {
            return loc.getBlockX() + "," + loc.getBlockY() + "," + loc.getBlockZ() + ":" + key;
        }

        @Override
        @Nullable
        public String get(@Nonnull Location location, @Nonnull String key) {
            return data.get(k(location, key));
        }

        @Override
        public void set(@Nonnull Location location, @Nonnull String key, @Nullable String value) {
            if (value == null) {
                data.remove(k(location, key));
            } else {
                data.put(k(location, key), value);
            }
        }
    }

    private static MachineProcessStore.ItemCodec simpleCodec() {
        return new MachineProcessStore.ItemCodec() {
            @Override
            @Nonnull
            public String encode(@Nonnull ItemStack[] items) {
                StringBuilder sb = new StringBuilder();
                for (int i = 0; i < items.length; i++) {
                    if (i > 0) {
                        sb.append(',');
                    }
                    sb.append(items[i].getType().name()).append('*').append(items[i].getAmount());
                }
                return sb.toString();
            }

            @Override
            @Nullable
            public ItemStack[] decode(@Nonnull String encoded) {
                if (encoded.isEmpty()) {
                    return new ItemStack[0];
                }
                try {
                    String[] parts = encoded.split(",");
                    List<ItemStack> list = new ArrayList<>(parts.length);
                    for (String p : parts) {
                        String[] kv = p.split("\\*");
                        if (kv.length != 2) {
                            return null;
                        }
                        Material mat = Material.valueOf(kv[0]);
                        int amt = Integer.parseInt(kv[1]);
                        list.add(item(mat, amt));
                    }
                    return list.toArray(new ItemStack[0]);
                } catch (IllegalArgumentException ex) {
                    return null;
                }
            }
        };
    }
}
