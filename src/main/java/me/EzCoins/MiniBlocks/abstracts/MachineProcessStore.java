package me.EzCoins.MiniBlocks.abstracts;

import me.mrCookieSlime.Slimefun.Objects.SlimefunItem.abstractItems.MachineRecipe;
import me.mrCookieSlime.Slimefun.api.BlockStorage;
import org.bukkit.Location;
import org.bukkit.World;
import org.bukkit.configuration.InvalidConfigurationException;
import org.bukkit.configuration.file.YamlConfiguration;
import org.bukkit.inventory.ItemStack;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.logging.Logger;

/**
 * Thread-safe, BlockStorage-backed state store for {@link AbstractMachineBlock} operations.
 * Persists active recipes and remaining ticks across server restarts and coordinates atomic
 * completion vs. break refund to prevent both item loss and duplication.
 */
public final class MachineProcessStore {

    public static final String STATE_KEY = "mb_proc_state";
    private static final String FORMAT_VERSION = "v1";

    public interface StorageAdapter {
        @Nullable
        String get(@Nonnull Location location, @Nonnull String key);

        void set(@Nonnull Location location, @Nonnull String key, @Nullable String value);
    }

    public interface ItemCodec {
        @Nonnull
        String encode(@Nonnull ItemStack[] items);

        @Nullable
        ItemStack[] decode(@Nonnull String encoded);
    }

    public record BlockKey(String world, int x, int y, int z) {
        public static BlockKey of(@Nonnull Location location) {
            World w = location.getWorld();
            String worldName = w != null ? w.getName() : "";
            return new BlockKey(worldName, location.getBlockX(), location.getBlockY(), location.getBlockZ());
        }
    }

    public static final class ActiveOperation {
        private final MachineRecipe recipe;
        private final ItemStack[] consumedInputs;
        private final ItemStack[] outputs;
        private final int totalTicks;
        private volatile int remainingTicks;
        private final AtomicBoolean claimed = new AtomicBoolean(false);

        ActiveOperation(
                @Nonnull MachineRecipe recipe,
                @Nonnull ItemStack[] consumedInputs,
                @Nonnull ItemStack[] outputs,
                int totalTicks,
                int remainingTicks) {
            this.recipe = recipe;
            this.consumedInputs = cloneArray(consumedInputs);
            this.outputs = cloneArray(outputs);
            this.totalTicks = Math.max(0, totalTicks);
            this.remainingTicks = Math.max(0, remainingTicks);
        }

        @Nonnull
        public MachineRecipe getRecipe() {
            return recipe;
        }

        @Nonnull
        public ItemStack[] getConsumedInputs() {
            return cloneArray(consumedInputs);
        }

        @Nonnull
        public ItemStack[] getOutputs() {
            return cloneArray(outputs);
        }

        public int getTotalTicks() {
            return totalTicks;
        }

        public int getRemainingTicks() {
            return remainingTicks;
        }

        void setRemainingTicks(int remainingTicks) {
            this.remainingTicks = Math.max(0, remainingTicks);
        }

        boolean tryClaim() {
            return claimed.compareAndSet(false, true);
        }

        boolean isClaimed() {
            return claimed.get();
        }
    }

    private final StorageAdapter storage;
    private final ItemCodec codec;
    private final Logger logger;
    private final Map<BlockKey, ActiveOperation> active = new ConcurrentHashMap<>();
    private final Set<BlockKey> corruptKeys = ConcurrentHashMap.newKeySet();

    public MachineProcessStore() {
        this(defaultStorageAdapter(), defaultYamlCodec(), null);
    }

    public MachineProcessStore(@Nonnull StorageAdapter storage, @Nonnull ItemCodec codec, @Nullable Logger logger) {
        this.storage = Objects.requireNonNull(storage, "storage");
        this.codec = Objects.requireNonNull(codec, "codec");
        this.logger = logger;
    }

    @Nonnull
    public ActiveOperation start(
            @Nonnull Location location,
            @Nonnull MachineRecipe recipe,
            @Nonnull ItemStack[] consumedInputs) {
        BlockKey key = BlockKey.of(location);
        corruptKeys.remove(key);
        int ticks = Math.max(0, recipe.getTicks());
        ActiveOperation op = new ActiveOperation(recipe, consumedInputs, recipe.getOutput(), ticks, ticks);
        active.put(key, op);
        persist(location, op);
        return op;
    }

    @Nullable
    public ActiveOperation getOrLoad(@Nonnull Location location) {
        BlockKey key = BlockKey.of(location);
        ActiveOperation cached = active.get(key);
        if (cached != null) {
            return cached.isClaimed() ? null : cached;
        }
        if (corruptKeys.contains(key)) {
            return null;
        }
        String raw = storage.get(location, STATE_KEY);
        if (raw == null || raw.isEmpty()) {
            return null;
        }
        ActiveOperation loaded = deserialize(raw);
        if (loaded == null) {
            corruptKeys.add(key);
            if (logger != null) {
                logger.warning("Ignoring corrupt MiniBlocks machine state at " + key + " (preserved in BlockStorage)");
            }
            return null;
        }
        ActiveOperation existing = active.putIfAbsent(key, loaded);
        return existing != null ? (existing.isClaimed() ? null : existing) : loaded;
    }

    public void updateRemaining(@Nonnull Location location, @Nonnull ActiveOperation op, int newRemainingTicks) {
        if (op.isClaimed()) {
            return;
        }
        BlockKey key = BlockKey.of(location);
        if (active.get(key) != op) {
            return;
        }
        op.setRemainingTicks(newRemainingTicks);
        persist(location, op);
    }

    /**
     * Atomically completes the operation. Returns {@code true} only for the single caller
     * that wins the race against {@link #claimForBreak(Location)}.
     */
    public boolean complete(@Nonnull Location location, @Nonnull ActiveOperation op) {
        if (!op.tryClaim()) {
            return false;
        }
        // Clear persistent storage BEFORE removing from the active map so a concurrent
        // claimForBreak() cannot observe active==null while stale storage is still present.
        storage.set(location, STATE_KEY, null);
        BlockKey key = BlockKey.of(location);
        active.remove(key, op);
        return true;
    }

    /**
     * Atomically claims any in-flight operation (including one persisted in BlockStorage
     * that has not ticked yet since restart) for refund on block break.
     */
    @Nullable
    public ActiveOperation claimForBreak(@Nonnull Location location) {
        BlockKey key = BlockKey.of(location);
        ActiveOperation op = active.remove(key);
        if (op == null && !corruptKeys.remove(key)) {
            String raw = storage.get(location, STATE_KEY);
            if (raw != null && !raw.isEmpty()) {
                op = deserialize(raw);
            }
        }
        storage.set(location, STATE_KEY, null);
        if (op == null || !op.tryClaim()) {
            return null;
        }
        return op;
    }

    public void clearCache() {
        active.clear();
        corruptKeys.clear();
    }

    private void persist(@Nonnull Location location, @Nonnull ActiveOperation op) {
        String encoded = serialize(op);
        storage.set(location, STATE_KEY, encoded);
    }

    @Nonnull
    String serialize(@Nonnull ActiveOperation op) {
        String inputsB64 = codec.encode(op.consumedInputs);
        String outputsB64 = codec.encode(op.outputs);
        return FORMAT_VERSION + ":" + op.getRemainingTicks() + ":" + op.getTotalTicks() + ":" + inputsB64 + ":" + outputsB64;
    }

    @Nullable
    ActiveOperation deserialize(@Nonnull String raw) {
        String[] parts = raw.split(":", -1);
        if (parts.length != 5 || !FORMAT_VERSION.equals(parts[0])) {
            return null;
        }
        int remaining;
        int total;
        try {
            remaining = Integer.parseInt(parts[1]);
            total = Integer.parseInt(parts[2]);
        } catch (NumberFormatException ex) {
            return null;
        }
        if (remaining < 0 || total < 0) {
            return null;
        }
        ItemStack[] inputs = codec.decode(parts[3]);
        ItemStack[] outputs = codec.decode(parts[4]);
        if (inputs == null || outputs == null || outputs.length == 0) {
            return null;
        }
        MachineRecipe recipe = new MachineRecipe(0, cloneArray(inputs), cloneArray(outputs));
        recipe.setTicks(total);
        return new ActiveOperation(recipe, inputs, outputs, total, Math.min(remaining, total));
    }

    @Nonnull
    public static ItemStack[] cloneArray(@Nullable ItemStack[] items) {
        if (items == null || items.length == 0) {
            return new ItemStack[0];
        }
        List<ItemStack> out = new ArrayList<>(items.length);
        for (ItemStack item : items) {
            if (item != null) {
                out.add(item.clone());
            }
        }
        return out.toArray(new ItemStack[0]);
    }

    private static StorageAdapter defaultStorageAdapter() {
        return new StorageAdapter() {
            @Override
            public String get(@Nonnull Location location, @Nonnull String key) {
                return BlockStorage.getLocationInfo(location, key);
            }

            @Override
            public void set(@Nonnull Location location, @Nonnull String key, @Nullable String value) {
                BlockStorage.addBlockInfo(location, key, value);
            }
        };
    }

    static ItemCodec defaultYamlCodec() {
        return new ItemCodec() {
            @Override
            @Nonnull
            public String encode(@Nonnull ItemStack[] items) {
                YamlConfiguration yaml = new YamlConfiguration();
                List<ItemStack> list = new ArrayList<>(items.length);
                Collections.addAll(list, items);
                yaml.set("items", list);
                return Base64.getEncoder().encodeToString(yaml.saveToString().getBytes(StandardCharsets.UTF_8));
            }

            @Override
            @Nullable
            public ItemStack[] decode(@Nonnull String encoded) {
                try {
                    byte[] bytes = Base64.getDecoder().decode(encoded);
                    String yamlText = new String(bytes, StandardCharsets.UTF_8);
                    YamlConfiguration yaml = new YamlConfiguration();
                    yaml.loadFromString(yamlText);
                    List<?> rawList = yaml.getList("items");
                    if (rawList == null) {
                        return null;
                    }
                    List<ItemStack> items = new ArrayList<>(rawList.size());
                    for (Object element : rawList) {
                        if (!(element instanceof ItemStack stack)) {
                            return null;
                        }
                        items.add(stack.clone());
                    }
                    return items.toArray(new ItemStack[0]);
                } catch (IllegalArgumentException | InvalidConfigurationException ex) {
                    return null;
                }
            }
        };
    }
}
