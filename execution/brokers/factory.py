from core.config.settings import Settings
from core.logging import setup_logger
from execution.brokers.base import BrokerClient
from execution.brokers.paper_broker import PaperBrokerClient

logger = setup_logger("BrokerFactory")


def create_broker(cfg: Settings) -> BrokerClient:
    """
    The single place TRADING_MODE is interpreted. Everything above this
    layer (OrderManager, TradingEngine, strategies) only ever depends on
    the BrokerClient interface, so this is the one line that changes when
    going live — no other file needs to.
    """
    if cfg.TRADING_MODE == "live":
        # Imported lazily so a paper-mode process never even imports the
        # live broker's dependencies (websockets user-stream, HMAC signing).
        from execution.brokers.live_broker import LiveBrokerClient

        logger.critical(
            "TRADING_MODE=live — constructing the REAL Binance broker. "
            f"Testnet: {cfg.BINANCE_TESTNET}. This process can place real orders."
        )
        return LiveBrokerClient()

    logger.info("TRADING_MODE=paper — using the simulated PaperBrokerClient.")
    return PaperBrokerClient(starting_balance=cfg.INITIAL_PAPER_BALANCE)
