package com.bloxbean.cardano.yaci.core.config;

/**
 * YaciConfig is a singleton class that holds the configuration for Yaci.
 */
public enum YaciConfig {
    INSTANCE;

    private boolean returnBlockCbor;
    private boolean returnTxBodyCbor;
    private boolean returnFullTxCbor;

    /**
     * How BlockFetcher fetches a range: "auto" (default) sends one RequestRange and, if the node answers NoBlocks,
     * fetches the range again in windows of at most {@link #getMaxBlocksPerRange()} blocks; "windowed" always uses
     * windows; "single" always sends one RequestRange. System property: yaci.blockfetch.range-mode
     */
    private String blockFetchRangeMode = System.getProperty("yaci.blockfetch.range-mode", "auto");

    /**
     * Largest number of blocks per RequestRange in windowed mode. Amaru serves at most 1000 blocks per request and
     * Dingo max(5000, 3k). System property: yaci.blockfetch.max-blocks-per-range
     */
    private int maxBlocksPerRange = Integer.getInteger("yaci.blockfetch.max-blocks-per-range", 500);

    YaciConfig() {
        returnBlockCbor = false;
        returnTxBodyCbor = false;
        returnFullTxCbor = false;
    }

    /**
     * Returns true if the block cbor is returned
     * @return
     */
    public boolean isReturnBlockCbor() {
        return returnBlockCbor;
    }

    /**
     * Set to true to return block cbor
     * @param returnBlockCbor
     */
    public void setReturnBlockCbor(boolean returnBlockCbor) {
        this.returnBlockCbor = returnBlockCbor;
    }

    /**
     * Returns true if the transaction body cbor is returned
     * @return
     */
    public boolean isReturnTxBodyCbor() {
        return returnTxBodyCbor;
    }

    /**
     *
     * @param returnTxBodyCbor
     */
    public void setReturnTxBodyCbor(boolean returnTxBodyCbor) {
        this.returnTxBodyCbor = returnTxBodyCbor;
    }

    /**
     * Returns true if full transaction cbor is returned.
     * @return
     */
    public boolean isReturnFullTxCbor() {
        return returnFullTxCbor;
    }

    /**
     * Set to true to return full transaction cbor.
     * @param returnFullTxCbor
     */
    public void setReturnFullTxCbor(boolean returnFullTxCbor) {
        this.returnFullTxCbor = returnFullTxCbor;
    }

    public String getBlockFetchRangeMode() {
        return blockFetchRangeMode;
    }

    /**
     * @param blockFetchRangeMode "auto", "windowed" or "single"
     */
    public void setBlockFetchRangeMode(String blockFetchRangeMode) {
        this.blockFetchRangeMode = blockFetchRangeMode;
    }

    public int getMaxBlocksPerRange() {
        return maxBlocksPerRange;
    }

    public void setMaxBlocksPerRange(int maxBlocksPerRange) {
        if (maxBlocksPerRange < 1)
            throw new IllegalArgumentException("maxBlocksPerRange must be at least 1");
        this.maxBlocksPerRange = maxBlocksPerRange;
    }
}
