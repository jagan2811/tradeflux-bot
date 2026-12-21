// Coin categories for the Create Bot symbol picker -- the one place they're
// kept. Edit this file to reclassify a coin or add one; the screen reads it
// as window.COIN_CATEGORIES (a plain <script>, like manifest.js, so it also
// works when the dashboard is opened straight from disk).
//
// coins: the symbols bots can trade, in market-cap order. They're the top
//   coins by market cap (CoinGecko, Sep 2026) with a TRADING perpetual on
//   the connected Binance Futures, excluding stablecoins and wrapped/staked
//   tokens. The first 50 are the original roster (CC added
//   later); the rest follow in market-cap order, using the USDC pair where
//   one exists (lower taker fee) and USDT otherwise. Because many large-cap
//   coins have no futures contract, the list reaches down to about #197 by
//   market cap. Every symbol allows at least 20x leverage (Binance caps some
//   listings at 5x, where a 20x bot's orders are rejected), so coins below
//   that are left out. Dec 2026, checked on the real exchange: M, AKE (10x)
//   and AI (not trading) replaced by CC, PUMP and ICP.
//   Then ADA, HBAR, CRV, VVV, TRUMP, BR, SYRUP and Q removed (under 50x), leaving 92. Within a category the picker lists coins in this order.
//   Each coin sits in exactly one category -- its main sector -- so picking a
//   category never selects coins shown under another.
// categories: display names and order. A coin whose category is "other" or
//   unknown shows under Other, so nothing is left out.
// Coin names come from the logo manifest (window.COIN_LOGOS).
window.COIN_CATEGORIES = {
    categories: [
        { id: "meme", name: "Meme coins" },
        { id: "l1", name: "Layer 1" },
        { id: "l2", name: "Layer 2" },
        { id: "defi", name: "DeFi" },
        { id: "ai", name: "AI and big data" },
        { id: "gaming", name: "Gaming and metaverse" },
        { id: "infra", name: "Infrastructure" },
        { id: "depin", name: "DePIN" },
        { id: "rwa", name: "RWA (real-world assets)" },
        { id: "exchange", name: "Exchange tokens" },
        { id: "other", name: "Other" },
    ],
    coins: [
        ["BTCUSDT", "l1"],
        ["ETHUSDT", "l1"],
        ["SOLUSDT", "l1"],
        ["BNBUSDC", "exchange"],
        ["LINKUSDC", "infra"],
        ["LTCUSDC", "l1"],
        ["XRPUSDC", "l1"],
        ["XLMUSDT", "l1"],
        ["BCHUSDC", "l1"],
        ["TRXUSDT", "l1"],
        ["DOGEUSDC", "meme"],
        ["ZECUSDC", "l1"],
        ["HYPEUSDT", "defi"],
        ["XMRUSDT", "l1"],
        ["UNIUSDC", "defi"],
        ["AVAXUSDC", "l1"],
        ["NEARUSDC", "l1"],
        ["1000SHIBUSDC", "meme"],
        ["SUIUSDC", "l1"],
        ["TAOUSDT", "ai"],
        ["CCUSDT", "l1"],
        ["AAVEUSDC", "defi"],
        ["ASTERUSDT", "defi"],
        ["DOTUSDT", "l1"],
        ["ONDOUSDT", "rwa"],
        ["MORPHOUSDT", "defi"],
        ["WLDUSDC", "ai"],
        ["ENAUSDC", "defi"],
        ["1000PEPEUSDC", "meme"],
        ["SKYUSDT", "defi"],
        ["ETCUSDT", "l1"],
        ["POLUSDT", "l2"],
        ["KASUSDT", "l1"],
        ["ARBUSDC", "l2"],
        ["QNTUSDT", "infra"],
        ["ATOMUSDT", "l1"],
        ["ALGOUSDT", "l1"],
        ["JUPUSDT", "defi"],
        ["DASHUSDT", "l1"],
        ["RENDERUSDT", "ai"],
        ["CAKEUSDT", "defi"],
        ["FILUSDC", "depin"],
        ["VETUSDT", "l1"],
        ["INJUSDT", "l1"],
        ["APTUSDT", "l1"],
        ["STXUSDT", "l2"],
        ["PYTHUSDT", "infra"],
        ["FETUSDT", "ai"],
        // 51-100
        ["PUMPUSDT", "meme"],
        ["ICPUSDT", "l1"],
        ["WLFIUSDC", "defi"],
        ["JSTUSDT", "defi"],
        ["AEROUSDT", "defi"],
        ["ETHFIUSDC", "defi"],
        ["PENGUUSDC", "meme"],
        ["ZROUSDT", "infra"],
        ["VIRTUALUSDT", "ai"],
        ["SEIUSDT", "l1"],
        ["TIAUSDC", "infra"],
        ["PENDLEUSDT", "defi"],
        ["BSVUSDT", "l1"],
        ["NIGHTUSDT", "other"],
        ["SPXUSDT", "meme"],
        ["LDOUSDT", "defi"],
        ["GRASSUSDT", "depin"],
        ["UBUSDT", "other"],
        ["XTZUSDT", "l1"],
        ["OPUSDT", "l2"],
        ["SUNUSDT", "defi"],
        ["1000BONKUSDC", "meme"],
        ["JTOUSDT", "defi"],
        ["ARUSDT", "depin"],
        ["1000LUNCUSDT", "l1"],
        ["GRTUSDT", "infra"],
        ["STRKUSDT", "l2"],
        ["ENSUSDT", "infra"],
        ["CFXUSDT", "l1"],
        ["USELESSUSDT", "meme"],
        ["1000FLOKIUSDT", "meme"],
        ["KMNOUSDT", "defi"],
        ["RUNEUSDT", "defi"],
        ["EIGENUSDT", "infra"],
        ["TWTUSDT", "other"],
        ["WIFUSDC", "meme"],
        ["COMPUSDT", "defi"],
        ["IOTAUSDT", "l1"],
        ["JASMYUSDT", "depin"],
        ["THETAUSDT", "depin"],
        // Replacements for coins capped below 20x leverage (STABLE, XPL, KITE, MON)
        ["KAIAUSDT", "l1"],
        ["AKTUSDT", "depin"],
        ["AXSUSDT", "gaming"],
        ["FARTCOINUSDT", "meme"],
    ],
};
