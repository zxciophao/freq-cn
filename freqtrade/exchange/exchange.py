# pragma pylint: disable=W0603
# pragma pylint：禁用=W0603
"""
Cryptocurrency Exchanges support
加密货币交易所支持
"""

import asyncio
import inspect
import logging
import signal
from collections.abc import Coroutine, Generator
from copy import deepcopy
from datetime import UTC, datetime, timedelta
from math import floor, isnan
from threading import Lock
from typing import Any, Literal, TypeGuard, TypeVar

import ccxt
import ccxt.pro as ccxt_pro
from ccxt import TICK_SIZE
from dateutil import parser
from pandas import DataFrame, concat

from freqtrade.configuration import remove_exchange_credentials
from freqtrade.constants import (
    DEFAULT_AMOUNT_RESERVE_PERCENT,
    DEFAULT_TRADES_COLUMNS,
    NON_OPEN_EXCHANGE_STATES,
    BidAsk,
    BuySell,
    Config,
    EntryExit,
    ExchangeConfig,
    ListPairsWithTimeframes,
    MakerTaker,
    OBLiteral,
    PairWithTimeframe,
)
from freqtrade.data.converter import (
    clean_ohlcv_dataframe,
    ohlcv_to_dataframe,
    trades_df_remove_duplicates,
    trades_dict_to_list,
    trades_list_to_df,
)
from freqtrade.enums import (
    OPTIMIZE_MODES,
    TRADE_MODES,
    CandleType,
    MarginMode,
    PriceType,
    RunMode,
    TradingMode,
)
from freqtrade.exceptions import (
    ConfigurationError,
    DDosProtection,
    ExchangeError,
    InsufficientFundsError,
    InvalidOrderException,
    OperationalException,
    PricingError,
    RetryableOrderError,
    TemporaryError,
)
from freqtrade.exchange.common import (
    API_FETCH_ORDER_RETRY_COUNT,
    retrier,
    retrier_async,
)
from freqtrade.exchange.exchange_types import (
    CcxtBalances,
    CcxtOrder,
    CcxtPosition,
    FtHas,
    FundingRate,
    LeverageTier,
    OHLCVResponse,
    OrderBook,
    Ticker,
    Tickers,
)
from freqtrade.exchange.exchange_utils import (
    ROUND,
    ROUND_DOWN,
    ROUND_UP,
    amount_to_contract_precision,
    amount_to_contracts,
    amount_to_precision,
    contracts_to_amount,
    date_minus_candles,
    is_exchange_known_ccxt,
    market_is_active,
    price_to_precision,
)
from freqtrade.exchange.exchange_utils_timeframe import (
    timeframe_to_minutes,
    timeframe_to_msecs,
    timeframe_to_next_date,
    timeframe_to_prev_date,
    timeframe_to_seconds,
)
from freqtrade.exchange.exchange_ws import ExchangeWS
from freqtrade.misc import (
    chunks,
    deep_merge_dicts,
    file_dump_json,
    file_load_json,
    safe_value_fallback,
)
from freqtrade.util import FtTTLCache, PeriodicCache, dt_from_ts, dt_now
from freqtrade.util.datetime_helpers import dt_humanize_delta, dt_ts, format_ms_time


logger = logging.getLogger(__name__)

T = TypeVar("T")


class Exchange:
    # Parameters to add directly to buy/sell calls (like agreeing to trading agreement)
    # 直接添加到买入/卖出调用的参数（例如同意交易协议）
    _params: dict = {}

    # Additional parameters - added to the ccxt object
    # 附加参数 - 添加到 ccxt 对象
    _ccxt_params: dict = {}

    # Dict to specify which options each exchange implements
    # 字典指定每个交易所实现哪些选项
    # This defines defaults, which can be selectively overridden by subclasses using _ft_has
    # 这定义了默认值，子类可以使用 _ft_has 有选择地覆盖默认值
    # or by specifying them in the configuration.
    # 或者通过在配置中指定它们。
    _ft_has_default: FtHas = {
        "stoploss_on_exchange": False,
        "stop_price_param": "stopLossPrice",  # Used for stoploss_on_exchange request
        # 用于stoploss_on_exchange请求
        "stop_price_prop": "stopLossPrice",  # Used for stoploss_on_exchange response parsing
        # 用于stoploss_on_exchange响应解析
        "stoploss_order_types": {},
        "stoploss_blocks_assets": True,  # By default stoploss orders block assets
        # 默认情况下，止损订单会阻止资产
        "stoploss_query_requires_stop_flag": False,  # Require "stop": True" to fetch stop orders
        # 要求“stop”：True”才能获取止损单
        "order_time_in_force": ["GTC"],
        "ohlcv_params": {},
        "ohlcv_has_history": True,  # Some exchanges (Kraken) don't provide history via ohlcv
        # 一些交易所（Kraken）不通过 OHLCV 提供历史记录
        "ohlcv_partial_candle": True,
        "ohlcv_require_since": False,
        "download_data_parallel_quick": True,
        "always_require_api_keys": False,  # purge API keys for Dry-run. Must default to false.
        # 清除试运行的 API 密钥。必须默认为 false。
        # Check https://github.com/ccxt/ccxt/issues/10767 for removal of ohlcv_volume_currency
        # 检查 https://github.com/ccxt/ccxt/issues/10767 删除 OHLCV_volume_currency
        "ohlcv_volume_currency": "base",  # "base" or "quote"
        # “基础”或“引用”
        "tickers_have_quoteVolume": True,
        "tickers_have_percentage": True,
        "tickers_have_bid_ask": True,  # bid / ask empty for fetch_tickers
        # fetch_tickers 的出价/询问为空
        "tickers_have_price": True,
        "trades_limit": 1000,  # Limit for 1 call to fetch_trades
        # 限制 1 次调用 fetch_trades
        "trades_pagination": "time",  # Possible are "time" or "id"
        # 可能是“时间”或“id”
        "trades_pagination_arg": "since",
        "trades_has_history": False,
        "l2_limit_range": None,
        "l2_limit_range_required": True,  # Allow Empty L2 limit (kucoin)
        # 允许空 L2 限制 (kucoin)
        "l2_limit_upper": None,  # Upper limit for L2 limit
        # L2 限制上限
        "mark_ohlcv_price": "mark",
        "mark_ohlcv_timeframe": "1h",
        "funding_fee_timeframe": "1h",
        "ccxt_futures_name": "swap",
        "needs_trading_fees": False,  # use fetch_trading_fees to cache fees
        # 使用 fetch_trading_fees 缓存费用
        "order_props_in_contracts": ["amount", "filled", "remaining"],
        "fetch_orders_limit_minutes": None,  # "fetch_orders" is not time-limited by default
        # “fetch_orders”默认没有时间限制
        # Override createMarketBuyOrderRequiresPrice where ccxt has it wrong
        # 覆盖 ccxt 错误的 createMarketBuyOrderRequiresPrice
        "marketOrderRequiresPrice": False,
        "exchange_has_overrides": {},  # Dictionary overriding ccxt's "has".
        # 字典覆盖 ccxt 的“has”。
        "proxy_coin_mapping": {},  # Mapping for proxy coins
        # 代理币的映射
        # Expected to be in the format {"fetchOHLCV": True} or {"fetchOHLCV": False}
        # 预计格式为 {"fetchOHLCV": True} 或 {"fetchOHLCV": False}
        "ws_enabled": False,  # Set to true for exchanges with tested websocket support
        # 对于经过测试的 websocket 支持的交换设置为 true
        "has_delisting": False,  # Set to true for exchanges that have delisting pair checks
        # 对于具有退市对检查功能的交易所设置为 true
    }
    _ft_has: FtHas = {}
    _ft_has_futures: FtHas = {}

    _supported_trading_mode_margin_pairs: list[tuple[TradingMode, MarginMode]] = [
        # Non-defined exchanges only support spot mode.
        # 非定义交易所仅支持现货模式。
        (TradingMode.SPOT, MarginMode.NONE),
    ]

    def __init__(
        self,
        config: Config,
        *,
        exchange_config: ExchangeConfig | None = None,
        validate: bool = True,
        load_leverage_tiers: bool = False,
    ) -> None:
        """
        Initializes this module with the given config,
        使用给定的配置初始化该模块，
        it does basic validation whether the specified exchange and pairs are valid.
        它执行基本验证指定的交换和对是否有效。
        :return: None
        中文：:返回: 无
        """
        self._api: ccxt.Exchange
        self._api_async: ccxt_pro.Exchange
        self._ws_async: ccxt_pro.Exchange = None
        self._exchange_ws: ExchangeWS | None = None
        self._markets: dict = {}
        self._trading_fees: dict[str, Any] = {}
        self._leverage_tiers: dict[str, list[LeverageTier]] = {}
        # Lock event loop. This is necessary to avoid race-conditions when using force* commands
        # 锁定事件循环。这对于避免使用强制*命令时的竞争条件是必要的
        # Due to funding fee fetching.
        # 由于收取资金费用。
        self._loop_lock = Lock()
        self.loop = self._init_async_loop()
        self._config: Config = config

        # Leverage properties
        # 杠杆属性
        self.trading_mode: TradingMode = TradingMode(
            self._config.get("trading_mode", self._supported_trading_mode_margin_pairs[0][0])
        )
        self.margin_mode: MarginMode = MarginMode(
            MarginMode(self._config.get("margin_mode"))
            if self._config.get("margin_mode")
            else self._supported_trading_mode_margin_pairs[0][1]
        )
        self._config["trading_mode"] = self.trading_mode
        self._config["margin_mode"] = self.margin_mode
        self._config["candle_type_def"] = CandleType.get_default(self.trading_mode)
        self.liquidation_buffer = self._config.get("liquidation_buffer", 0.05)

        exchange_conf: ExchangeConfig = (
            exchange_config if exchange_config else self._config["exchange"]
        )

        # Deep merge ft_has with default ft_has options
        # 使用默认 ft_has 选项深度合并 ft_has
        # Must be called before ft_has is used.
        # 必须在使用 ft_has 之前调用。
        self.build_ft_has(exchange_conf)

        # Holds last candle refreshed time of each pair
        # 保存每对最后一根K线的刷新时间
        self._pairs_last_refresh_time: dict[PairWithTimeframe, int] = {}
        # Timestamp of last markets refresh
        # 上次市场刷新的时间戳
        self._last_markets_refresh: int = 0

        self._cache_lock = Lock()
        # Cache for 10 minutes ...
        # 缓存10分钟...
        self._fetch_tickers_cache: FtTTLCache = FtTTLCache(maxsize=4, ttl=60 * 10)
        # Cache values for 300 to avoid frequent polling of the exchange for prices
        # 缓存值 300 以避免频繁轮询交易所价格
        # Caching only applies to RPC methods, so prices for open trades are still
        # 缓存仅适用于 RPC 方法，因此未平仓交易的价格仍然是
        # refreshed once every iteration.
        # 每次迭代刷新一次。
        # Shouldn't be too high either, as it'll freeze UI updates in case of open orders.
        # 也不应该太高，因为在未结订单的情况下它会冻结 UI 更新。
        self._exit_rate_cache: FtTTLCache = FtTTLCache(maxsize=100, ttl=300)
        self._entry_rate_cache: FtTTLCache = FtTTLCache(maxsize=100, ttl=300)

        # Holds candles
        # 持有K线
        self._klines: dict[PairWithTimeframe, DataFrame] = {}
        self._expiring_candle_cache: dict[tuple[str, int], PeriodicCache] = {}

        # Holds public_trades
        # 持有 public_trades
        self._trades: dict[PairWithTimeframe, DataFrame] = {}

        # Holds all open sell orders for dry_run
        # 持有 dry_run 的所有未平仓卖单
        self._dry_run_open_orders: dict[str, Any] = {}

        if self._config["dry_run"]:
            logger.info("Instance is running with dry_run enabled")
        logger.info(f"Using CCXT {ccxt.__version__}")

        # Don't remove exchange credentials for dry-run or if always_require_api_keys is set
        # 不要删除试运行或设置了always_require_api_keys的交换凭证
        remove_exchange_credentials(
            exchange_conf,
            not self._ft_has["always_require_api_keys"] and self._config.get("dry_run", False),
        )
        self.log_responses = exchange_conf.get("log_responses", False)

        # Assign this directly for easy access
        # 直接指定以方便访问
        self._ohlcv_partial_candle = self._ft_has["ohlcv_partial_candle"]

        # Initialize ccxt objects
        # 初始化 ccxt 对象
        ccxt_config = self._ccxt_config
        ccxt_config = deep_merge_dicts(exchange_conf.get("ccxt_config", {}), ccxt_config)
        ccxt_config = deep_merge_dicts(exchange_conf.get("ccxt_sync_config", {}), ccxt_config)

        self._api = self._init_ccxt(exchange_conf, True, ccxt_config)

        ccxt_async_config = self._ccxt_config
        ccxt_async_config = deep_merge_dicts(
            exchange_conf.get("ccxt_config", {}), ccxt_async_config
        )
        ccxt_async_config = deep_merge_dicts(
            exchange_conf.get("ccxt_async_config", {}), ccxt_async_config
        )
        self._api_async = self._init_ccxt(exchange_conf, False, ccxt_async_config)
        _has_watch_ohlcv = self.exchange_has("watchOHLCV") and self._ft_has["ws_enabled"]
        if (
            self._config["runmode"] in TRADE_MODES
            and exchange_conf.get("enable_ws", True)
            and _has_watch_ohlcv
        ):
            self._ws_async = self._init_ccxt(exchange_conf, False, ccxt_async_config)
            self._exchange_ws = ExchangeWS(self._config, self._ws_async)

        logger.info(f'Using Exchange "{self.name}"')
        self.required_candle_call_count = 1
        # Converts the interval provided in minutes in config to seconds
        # 将配置中以分钟为单位提供的间隔转换为秒
        self.markets_refresh_interval: int = (
            exchange_conf.get("markets_refresh_interval", 60) * 60 * 1000
        )

        if validate:
            # Initial markets load
            # 初始市场负载
            self.reload_markets(True, load_leverage_tiers=False)
            self.validate_config(self._config)

        if self.trading_mode != TradingMode.SPOT and load_leverage_tiers:
            self.fill_leverage_tiers()
        self.ft_additional_exchange_init()

    def __del__(self):
        """
        Destructor - clean up async stuff
        析构函数 - 清理异步内容
        """
        self.close()

    def close(self):
        if self._exchange_ws:
            self._exchange_ws.cleanup()
        logger.debug("Exchange object destroyed, closing async loop")
        if (
            getattr(self, "_api_async", None)
            and inspect.iscoroutinefunction(self._api_async.close)
            and self._api_async.session
        ):
            logger.debug("Closing async ccxt session.")
            self.loop.run_until_complete(self._api_async.close())
        if (
            self._ws_async
            and inspect.iscoroutinefunction(self._ws_async.close)
            and self._ws_async.session
        ):
            logger.debug("Closing ws ccxt session.")
            self.loop.run_until_complete(self._ws_async.close())

        if self.loop and not self.loop.is_closed():
            self.loop.close()

    def _init_async_loop(self) -> asyncio.AbstractEventLoop:
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        return loop

    def _set_startup_candle_count(self, config: Config) -> None:
        self._startup_candle_count: int = config.get("startup_candle_count", 0)
        self.required_candle_call_count = self.validate_required_startup_candles(
            self._startup_candle_count, config.get("timeframe", "")
        )

    def validate_config(self, config: Config) -> None:
        # Check if timeframe is available
        # 检查时间范围是否可用
        self.validate_timeframes(config.get("timeframe"))

        # Check if all pairs are available
        # 检查是否所有对都可用
        self.validate_stakecurrency(config["stake_currency"])
        self.validate_ordertypes(config.get("order_types", {}))
        self.validate_order_time_in_force(config.get("order_time_in_force", {}))
        self.validate_trading_mode_and_margin_mode(self.trading_mode, self.margin_mode)
        self.validate_pricing(config["exit_pricing"])
        self.validate_pricing(config["entry_pricing"])
        self.validate_orderflow(config["exchange"])
        self.validate_freqai(config)

        self._set_startup_candle_count(config)

    def _init_ccxt(
        self, exchange_config: dict[str, Any], sync: bool, ccxt_kwargs: dict[str, Any]
    ) -> ccxt.Exchange:
        """
        Initialize ccxt with given config and return valid ccxt instance.
        使用给定的配置初始化 ccxt 并返回有效的 ccxt 实例。
        """
        # Find matching class for the given exchange name
        # 查找给定交换名称的匹配类
        name = exchange_config["name"]
        if sync:
            ccxt_module = ccxt
        else:
            ccxt_module = ccxt_pro
            if not is_exchange_known_ccxt(name, ccxt_module):
                # Fall back to async if pro doesn't support this exchange
                # 如果专业版不支持此交换，则退回到异步
                import ccxt.async_support as ccxt_async

                ccxt_module = ccxt_async

        if not is_exchange_known_ccxt(name, ccxt_module):
            raise OperationalException(f"Exchange {name} is not supported by ccxt")

        ex_config = {
            "apiKey": exchange_config.get(
                "api_key", exchange_config.get("apiKey", exchange_config.get("key"))
            ),
            "secret": exchange_config.get("secret"),
            "password": exchange_config.get("password"),
            "uid": exchange_config.get("uid", ""),
            "accountId": exchange_config.get("account_id", exchange_config.get("accountId", "")),
            # DEX attributes:
            # 去中心化交易所属性：
            "walletAddress": exchange_config.get(
                "wallet_address", exchange_config.get("walletAddress")
            ),
            "privateKey": exchange_config.get("private_key", exchange_config.get("privateKey")),
        }
        if ccxt_kwargs:
            logger.info("Applying additional ccxt config: %s", ccxt_kwargs)
        if self._ccxt_params:
            # Inject static options after the above output to not confuse users.
            # 在上述输出后注入静态选项，以免混淆用户。
            ccxt_kwargs = deep_merge_dicts(self._ccxt_params, deepcopy(ccxt_kwargs))
        if ccxt_kwargs:
            ex_config.update(ccxt_kwargs)
        try:
            api = getattr(ccxt_module, name.lower())(ex_config)
        except (KeyError, AttributeError) as e:
            raise OperationalException(f"Exchange {name} is not supported") from e
        except ccxt.BaseError as e:
            raise OperationalException(f"Initialization of ccxt failed. Reason: {e}") from e

        return api

    @property
    def _ccxt_config(self) -> dict:
        # Parameters to add directly to ccxt sync/async initialization.
        # 直接添加到 ccxt 同步/异步初始化的参数。
        if self.trading_mode == TradingMode.MARGIN:
            return {"options": {"defaultType": "margin"}}
        elif self.trading_mode == TradingMode.FUTURES:
            return {"options": {"defaultType": self._ft_has["ccxt_futures_name"]}}
        else:
            return {}

    @property
    def name(self) -> str:
        """
        exchange Name (from ccxt)
        交换名称（来自 ccxt）
        """
        return self._api.name

    @property
    def id(self) -> str:
        """
        exchange ccxt id
        交换 ccxt id
        """
        return self._api.id

    @property
    def timeframes(self) -> list[str]:
        market_type = (
            "spot"
            if self.trading_mode != TradingMode.FUTURES
            else self._ft_has["ccxt_futures_name"]
        )
        timeframes = self._api.options.get("timeframes", {}).get(market_type)
        if timeframes is None:
            timeframes = self._api.timeframes
        return list((timeframes or {}).keys())

    @property
    def markets(self) -> dict[str, Any]:
        """
        exchange ccxt markets
        交易所 ccxt 市场
        """
        if not self._markets:
            logger.info("Markets were not loaded. Loading them now..")
            self.reload_markets(True)
        return self._markets

    @property
    def precisionMode(self) -> int:
        """
        Exchange ccxt precisionMode
        交换ccxt precisionMode
        """
        return self._api.precisionMode

    @property
    def precision_mode_price(self) -> int:
        """
        Exchange ccxt precisionMode used for price
        交易所 ccxt precisionMode 用于价格
        Workaround for ccxt limitation to not have precisionMode for price
        解决 ccxt 限制为价格没有 precisionMode 的解决方法
        if it differs for an exchange
        如果交换有所不同
        Might need to be updated if https://github.com/ccxt/ccxt/issues/20408 is fixed.
        如果 https://github.com/ccxt/ccxt/issues/20408 已修复，可能需要更新。
        """
        return self._api.precisionMode

    def ft_additional_exchange_init(self) -> None:
        """
        Wrapper around additional_exchange_init to simplify testing
        包装additional_exchange_init以简化测试
        """
        self.additional_exchange_init()

    def additional_exchange_init(self) -> None:
        """
        Additional exchange initialization logic.
        额外的交换初始化逻辑。
        .api will be available at this point.
        .api 此时将可用。
        Must be overridden in child methods if required.
        如果需要，必须在子方法中重写。
        """
        pass

    def _log_exchange_response(self, endpoint: str, response, *, add_info=None) -> None:
        """
        Log exchange responses
        记录交换响应
        """
        if self.log_responses:
            add_info_str = "" if add_info is None else f"{add_info}: "
            logger.info(f"API {endpoint}: {add_info_str}{response}")

    def ohlcv_candle_limit(
        self, timeframe: str, candle_type: CandleType, since_ms: int | None = None
    ) -> int:
        """
        Exchange ohlcv candle limit
        交易所 OHLCV K线限额
        Uses ohlcv_candle_limit_per_timeframe if the exchange has different limits
        如果交易所有不同的限制，则使用 OHLCV_candle_limit_per_timeframe
        per timeframe (e.g. bittrex), otherwise falls back to ohlcv_candle_limit
        每个时间范围（例如 bittrex），否则回退到 OHLCV_candle_limit
        :param timeframe: Timeframe to check
        中文：:param timeframe: 检查的时间范围
        :param candle_type: Candle-type
        中文：:param Candle_type: K线类型
        :param since_ms: Starting timestamp
        中文：:paramsince_ms: 开始时间戳
        :return: Candle limit as integer
        中文：:return: K线限制整数
        """

        ccxt_val = self.features(
            "spot" if candle_type == CandleType.SPOT else "futures", "fetchOHLCV", "limit", 500
        )
        if not isinstance(ccxt_val, float | int):
            ccxt_val = 500
        fallback_val = self._ft_has.get("ohlcv_candle_limit", ccxt_val)
        if candle_type == CandleType.FUNDING_RATE:
            fallback_val = self._ft_has.get("funding_fee_candle_limit", fallback_val)
        return int(
            self._ft_has.get("ohlcv_candle_limit_per_timeframe", {}).get(
                timeframe, str(fallback_val)
            )
        )

    def get_markets(
        self,
        base_currencies: list[str] | None = None,
        quote_currencies: list[str] | None = None,
        spot_only: bool = False,
        margin_only: bool = False,
        futures_only: bool = False,
        tradable_only: bool = True,
        active_only: bool = False,
    ) -> dict[str, Any]:
        """
        Return exchange ccxt markets, filtered out by base currency and quote currency
        返回兑换 ccxt 市场，按基础货币和报价货币筛选
        if this was requested in parameters.
        如果这是在参数中请求的。
        """
        markets = self.markets
        if not markets:
            raise OperationalException("Markets were not loaded.")

        if base_currencies:
            markets = {k: v for k, v in markets.items() if v["base"] in base_currencies}
        if quote_currencies:
            markets = {k: v for k, v in markets.items() if v["quote"] in quote_currencies}
        if tradable_only:
            markets = {k: v for k, v in markets.items() if self.market_is_tradable(v)}
        if spot_only:
            markets = {k: v for k, v in markets.items() if self.market_is_spot(v)}
        if margin_only:
            markets = {k: v for k, v in markets.items() if self.market_is_margin(v)}
        if futures_only:
            markets = {k: v for k, v in markets.items() if self.market_is_future(v)}
        if active_only:
            markets = {k: v for k, v in markets.items() if market_is_active(v)}
        return markets

    def get_quote_currencies(self) -> list[str]:
        """
        Return a list of supported quote currencies
        返回支持的报价货币列表
        """
        markets = self.markets
        return sorted(set([x["quote"] for _, x in markets.items()]))

    def get_pair_quote_currency(self, pair: str) -> str:
        """
        Return a pair's quote currency (base/quote:settlement)
        返回货币对的报价货币（基础/报价：结算）
        """
        return self.markets.get(pair, {}).get("quote", "")

    def get_pair_base_currency(self, pair: str) -> str:
        """
        Return a pair's base currency (base/quote:settlement)
        返回货币对的基础货币（基础/报价：结算）
        """
        return self.markets.get(pair, {}).get("base", "")

    def market_is_future(self, market: dict[str, Any]) -> bool:
        return (
            market.get(self._ft_has["ccxt_futures_name"], False) is True
            and market.get("type", False) == "swap"
            and market.get("linear", False) is True
        )

    def market_is_spot(self, market: dict[str, Any]) -> bool:
        return market.get("spot", False) is True

    def market_is_margin(self, market: dict[str, Any]) -> bool:
        return market.get("margin", False) is True

    def market_is_tradable(self, market: dict[str, Any]) -> bool:
        """
        Check if the market symbol is tradable by Freqtrade.
        检查市场符号是否可以通过 Freqtrade 进行交易。
        Ensures that Configured mode aligns to
        确保配置模式对齐
        """
        return (
            market.get("quote", None) is not None
            and market.get("base", None) is not None
            and (
                self.precisionMode != TICK_SIZE
                # Too low precision will falsify calculations
                # 精度太低会导致计算错误
                or market.get("precision", {}).get("price") is None
                or market.get("precision", {}).get("price") > 1e-11
            )
            and (
                (self.trading_mode == TradingMode.SPOT and self.market_is_spot(market))
                or (self.trading_mode == TradingMode.MARGIN and self.market_is_margin(market))
                or (self.trading_mode == TradingMode.FUTURES and self.market_is_future(market))
            )
        )

    def klines(self, pair_interval: PairWithTimeframe, copy: bool = True) -> DataFrame:
        if pair_interval in self._klines:
            return self._klines[pair_interval].copy() if copy else self._klines[pair_interval]
        else:
            return DataFrame()

    def trades(self, pair_interval: PairWithTimeframe, copy: bool = True) -> DataFrame:
        if pair_interval in self._trades:
            if copy:
                return self._trades[pair_interval].copy()
            else:
                return self._trades[pair_interval]
        else:
            return DataFrame(columns=DEFAULT_TRADES_COLUMNS)

    def get_contract_size(self, pair: str) -> float | None:
        if self.trading_mode == TradingMode.FUTURES:
            market = self.markets.get(pair, {})
            contract_size: float = 1.0
            if not market:
                return None
            if market.get("contractSize") is not None:
                # ccxt has contractSize in markets as string
                # ccxt 将市场中的contractSize 作为字符串
                contract_size = float(market["contractSize"])
            return contract_size
        else:
            return 1

    def _trades_contracts_to_amount(self, trades: list) -> list:
        if len(trades) > 0 and "symbol" in trades[0]:
            contract_size = self.get_contract_size(trades[0]["symbol"])
            if contract_size != 1:
                for trade in trades:
                    trade["amount"] = trade["amount"] * contract_size
        return trades

    def _order_contracts_to_amount(self, order: CcxtOrder) -> CcxtOrder:
        if "symbol" in order and order["symbol"] is not None:
            contract_size = self.get_contract_size(order["symbol"])
            if contract_size != 1:
                for prop in self._ft_has.get("order_props_in_contracts", []):
                    if prop in order and order[prop] is not None:
                        order[prop] = order[prop] * contract_size
        return order

    def _amount_to_contracts(self, pair: str, amount: float) -> float:
        contract_size = self.get_contract_size(pair)
        return amount_to_contracts(amount, contract_size)

    def _contracts_to_amount(self, pair: str, num_contracts: float) -> float:
        contract_size = self.get_contract_size(pair)
        return contracts_to_amount(num_contracts, contract_size)

    def amount_to_contract_precision(self, pair: str, amount: float) -> float:
        """
        Helper wrapper around amount_to_contract_precision
        amount_to_contract_ precision 的辅助包装器
        """
        contract_size = self.get_contract_size(pair)

        return amount_to_contract_precision(
            amount, self.get_precision_amount(pair), self.precisionMode, contract_size
        )

    def ws_connection_reset(self):
        """
        called at regular intervals to reset the websocket connection
        定期调用以重置 websocket 连接
        """
        if self._exchange_ws:
            self._exchange_ws.reset_connections()

    async def _api_reload_markets(self, reload: bool = False) -> None:
        try:
            await self._api_async.load_markets(reload=reload, params={})
        except ccxt.DDoSProtection as e:
            raise DDosProtection(e) from e
        except (ccxt.OperationFailed, ccxt.ExchangeError) as e:
            raise TemporaryError(
                f"Error in reload_markets due to {e.__class__.__name__}. Message: {e}"
            ) from e
        except ccxt.BaseError as e:
            raise TemporaryError(e) from e

    def _load_async_markets(self, reload: bool = False) -> None:
        try:
            with self._loop_lock:
                markets = self.loop.run_until_complete(self._api_reload_markets(reload=reload))

            if isinstance(markets, Exception):
                raise markets
            return None
        except TimeoutError as e:
            logger.warning("Could not load markets. Reason: %s", e)
            raise TemporaryError from e

    def reload_markets(self, force: bool = False, *, load_leverage_tiers: bool = True) -> None:
        """
        Reload / Initialize markets both sync and async if refresh interval has passed
        如果刷新间隔已过，则重新加载/初始化同步和异步市场

        """
        # Check whether markets have to be reloaded
        # 检查市场是否需要重新加载
        is_initial = self._last_markets_refresh == 0
        if (
            not force
            and self._last_markets_refresh > 0
            and (self._last_markets_refresh + self.markets_refresh_interval > dt_ts())
        ):
            return None
        logger.debug("Performing scheduled market reload..")
        try:
            # on initial load, we retry 3 times to ensure we get the markets
            # 在初始加载时，我们重试 3 次以确保我们获得市场
            retries: int = 3 if force else 0
            # Reload async markets, then assign them to sync api
            # 重新加载异步市场，然后将它们分配给同步 api
            retrier(self._load_async_markets, retries=retries)(reload=True)
            self._markets = self._api_async.markets
            self._api.set_markets_from_exchange(self._api_async)
            # Assign options array, as it contains some temporary information from the exchange.
            # 分配选项数组，因为它包含来自交换的一些临时信息。
            # ccxt does not implicitly copy options over in set_markets_from_exchange
            # ccxt 不会隐式复制 set_markets_from_exchange 中的选项
            self._api.options = self._api_async.options
            if self._exchange_ws:
                # Set markets to avoid reloading on websocket api
                # 设置市场以避免在 websocket api 上重新加载
                self._ws_async.set_markets_from_exchange(self._api_async)
                self._ws_async.options = self._api.options
            self._last_markets_refresh = dt_ts()

            if is_initial and self._ft_has["needs_trading_fees"]:
                self._trading_fees = self.fetch_trading_fees()

            if load_leverage_tiers and self.trading_mode == TradingMode.FUTURES:
                self.fill_leverage_tiers()
        except (ccxt.BaseError, TemporaryError):
            logger.exception("Could not load markets.")

    def validate_stakecurrency(self, stake_currency: str) -> None:
        """
        Checks stake-currency against available currencies on the exchange.
        根据交易所上的可用货币检查质押货币。
        Only runs on startup. If markets have not been loaded, there's been a problem with
        仅在启动时运行。如果市场尚未加载，则存在问题
        the connection to the exchange.
        与交换的连接。
        :param stake_currency: Stake-currency to validate
        中文：:param shot_currency: 要验证的权益货币
        :raise: OperationalException if stake-currency is not available.
        中文：:raise: 如果权益货币不可用，则出现OperationalException。
        """
        if not self._markets:
            raise OperationalException(
                "Could not load markets, therefore cannot start. "
                "Please investigate the above error for more details."
            )
        quote_currencies = self.get_quote_currencies()
        if stake_currency not in quote_currencies:
            raise ConfigurationError(
                f"{stake_currency} is not available as stake on {self.name}. "
                f"Available currencies are: {', '.join(quote_currencies)}"
            )

    def get_valid_pair_combination(self, curr_1: str, curr_2: str) -> Generator[str, None, None]:
        """
        Get valid pair combination of curr_1 and curr_2 by trying both combinations.
        通过尝试这两种组合来获取 curr_1 和 curr_2 的有效对组合。
        """
        yielded = False
        for pair in (
            f"{curr_1}/{curr_2}",
            f"{curr_2}/{curr_1}",
            f"{curr_1}/{curr_2}:{curr_2}",
            f"{curr_2}/{curr_1}:{curr_1}",
        ):
            if pair in self.markets and self.markets[pair].get("active"):
                yielded = True
                yield pair
        if not yielded:
            raise ValueError(f"Could not combine {curr_1} and {curr_2} to get a valid pair.")

    def validate_timeframes(self, timeframe: str | None) -> None:
        """
        Check if timeframe from config is a supported timeframe on the exchange
        检查配置中的时间范围是否是交易所支持的时间范围
        """
        if not hasattr(self._api, "timeframes") or self._api.timeframes is None:
            # If timeframes attribute is missing (or is None), the exchange probably
            # 如果 timeframes 属性丢失（或者为 None），则交易所可能
            # has no fetchOHLCV method.
            # 没有 fetchOHLCV 方法。
            # Therefore we also show that.
            # 因此我们也表明了这一点。
            raise OperationalException(
                f"The ccxt library does not provide the list of timeframes "
                f"for the exchange {self.name} and this exchange "
                f"is therefore not supported. ccxt fetchOHLCV: {self.exchange_has('fetchOHLCV')}"
            )

        if timeframe and (timeframe not in self.timeframes):
            raise ConfigurationError(
                f"Invalid timeframe '{timeframe}'. This exchange supports: {self.timeframes}"
            )

        if (
            timeframe
            and self._config["runmode"] != RunMode.UTIL_EXCHANGE
            and timeframe_to_minutes(timeframe) < 1
        ):
            raise ConfigurationError("Timeframes < 1m are currently not supported by Freqtrade.")

    def validate_ordertypes(self, order_types: dict) -> None:
        """
        Checks if order-types configured in strategy/config are supported
        检查是否支持策略/配置中配置的订单类型
        """
        if any(v == "market" for k, v in order_types.items()):
            if not self.exchange_has("createMarketOrder"):
                raise ConfigurationError(f"Exchange {self.name} does not support market orders.")
        self.validate_stop_ordertypes(order_types)

    def validate_stop_ordertypes(self, order_types: dict) -> None:
        """
        Validate stoploss order types
        验证止损订单类型
        """
        if order_types.get("stoploss_on_exchange") and not self._ft_has.get(
            "stoploss_on_exchange", False
        ):
            raise ConfigurationError(f"On exchange stoploss is not supported for {self.name}.")
        if self.trading_mode == TradingMode.FUTURES:
            price_mapping = self._ft_has.get("stop_price_type_value_mapping", {}).keys()
            if (
                order_types.get("stoploss_on_exchange", False) is True
                and "stoploss_price_type" in order_types
                and order_types["stoploss_price_type"] not in price_mapping
            ):
                raise ConfigurationError(
                    f"On exchange stoploss price type is not supported for {self.name}."
                )

    def validate_pricing(self, pricing: dict) -> None:
        if pricing.get("use_order_book", False) and not self.exchange_has("fetchL2OrderBook"):
            raise ConfigurationError(f"Orderbook not available for {self.name}.")
        if not pricing.get("use_order_book", False) and (
            not self.exchange_has("fetchTicker") or not self._ft_has["tickers_have_price"]
        ):
            raise ConfigurationError(f"Ticker pricing not available for {self.name}.")

    def validate_order_time_in_force(self, order_time_in_force: dict) -> None:
        """
        Checks if order time in force configured in strategy/config are supported
        检查是否支持策略/配置中配置的有效订单时间
        """
        if any(
            v.upper() not in self._ft_has["order_time_in_force"]
            for k, v in order_time_in_force.items()
        ):
            raise ConfigurationError(
                f"Time in force policies are not supported for {self.name} yet."
            )

    def validate_orderflow(self, exchange: dict) -> None:
        if exchange.get("use_public_trades", False) and (
            not self.exchange_has("fetchTrades") or not self._ft_has["trades_has_history"]
        ):
            raise ConfigurationError(
                f"Trade data not available for {self.name}. Can't use orderflow feature."
            )

    def validate_freqai(self, config: Config) -> None:
        freqai_enabled = config.get("freqai", {}).get("enabled", False)
        override = config.get("freqai", {}).get("override_exchange_checks", False)
        if not override and freqai_enabled and not self._ft_has["ohlcv_has_history"]:
            raise ConfigurationError(
                f"Historic OHLCV data not available for {self.name}. Can't use freqAI."
            )
        elif override and freqai_enabled and not self._ft_has["ohlcv_has_history"]:
            logger.warning(
                "Overriding exchange checks for freqAI. Make sure that your exchange supports "
                "fetching historic OHLCV data, otherwise freqAI will not work."
            )

    def validate_required_startup_candles(self, startup_candles: int, timeframe: str) -> int:
        """
        Checks if required startup_candles is more than ohlcv_candle_limit().
        检查所需的startup_candles是否大于OHLCV_candle_limit()。
        Requires a grace-period of 5 candles - so a startup-period up to 494 is allowed by default.
        需要 5 根K线的宽限期 - 因此默认情况下允许长达 494 根K线的启动期。
        """

        candle_limit = self.ohlcv_candle_limit(
            timeframe,
            self._config["candle_type_def"],
            dt_ts(date_minus_candles(timeframe, startup_candles)) if timeframe else None,
        )
        # Require one more candle - to account for the still open candle.
        # 需要多一根K线 - 以说明仍打开的K线。
        candle_count = startup_candles + 1
        # Allow 5 calls to the exchange per pair
        # 每对允许对交换机进行 5 次呼叫
        required_candle_call_count = int(
            (candle_count / candle_limit) + (0 if candle_count % candle_limit == 0 else 1)
        )
        if self._ft_has["ohlcv_has_history"]:
            if required_candle_call_count > 5:
                # Only allow 5 calls per pair to somewhat limit the impact
                # 每对只允许 5 次调用，以在一定程度上限制影响
                raise ConfigurationError(
                    f"This strategy requires {startup_candles} candles to start, "
                    f"which is more than 5x ({candle_limit * 5 - 1} candles) "
                    f"the amount of candles {self.name} provides for {timeframe}."
                )
        elif required_candle_call_count > 1:
            raise ConfigurationError(
                f"This strategy requires {startup_candles} candles to start, "
                f"which is more than ({candle_limit - 1} candles) "
                f"the amount of candles {self.name} provides for {timeframe}."
            )
        if required_candle_call_count > 1:
            logger.warning(
                f"Using {required_candle_call_count} calls to get OHLCV. "
                f"This can result in slower operations for the bot. Please check "
                f"if you really need {startup_candles} candles for your strategy."
            )
        return required_candle_call_count

    def validate_trading_mode_and_margin_mode(
        self,
        trading_mode: TradingMode,
        margin_mode: MarginMode | None,  # Only None when trading_mode = TradingMode.SPOT
        # 当 trade_mode = TradingMode.SPOT 时仅无
        allow_none_margin_mode: bool = False,
    ):
        """
        Checks if freqtrade can perform trades using the configured
        检查 Freqtrade 是否可以使用配置执行交易
        trading mode(Margin, Futures) and MarginMode(Cross, Isolated)
        交易模式（保证金、期货）和保证金模式（全仓、逐仓）
        Throws OperationalException:
        抛出操作异常：
            If the trading_mode/margin_mode type are not supported by freqtrade on this exchange
            如果该交易所的Freqtrade不支持trading_mode/margin_mode类型
        """
        if trading_mode == TradingMode.SPOT:
            return
        if allow_none_margin_mode and margin_mode is None:
            # Verify trading mode independent of margin mode
            # 验证独立于保证金模式的交易模式
            if not any(
                trading_mode == pair[0] for pair in self._supported_trading_mode_margin_pairs
            ):
                raise ConfigurationError(
                    f"Freqtrade does not support '{trading_mode}' on {self.name}."
                )

        if not allow_none_margin_mode and (
            (trading_mode, margin_mode) not in self._supported_trading_mode_margin_pairs
        ):
            mm_value = margin_mode and margin_mode.value
            raise ConfigurationError(
                f"Freqtrade does not support '{mm_value}' '{trading_mode}' on {self.name}."
            )

    @classmethod
    def combine_ft_has(cls, include_futures: bool) -> FtHas:
        """
        Combine all ft_has options from the class hierarchy.
        组合类层次结构中的所有 ft_has 选项。
        Child classes override parent classes.
        子类覆盖父类。
        Doesn't apply overrides from the configuration.
        不应用配置中的覆盖。
        """
        _ft_has = deep_merge_dicts(cls._ft_has, deepcopy(cls._ft_has_default))

        if include_futures:
            _ft_has = deep_merge_dicts(cls._ft_has_futures, _ft_has)
        return _ft_has

    def build_ft_has(self, exchange_conf: ExchangeConfig) -> None:
        """
        Deep merge ft_has with default ft_has options
        使用默认 ft_has 选项深度合并 ft_has
        and with exchange_conf._ft_has_params if available.
        并使用 Exchange_conf._ft_has_params（如果可用）。
        This is called on initialization of the exchange object.
        这是在交换对象初始化时调用的。
        It must be called before ft_has is used.
        必须在使用 ft_has 之前调用它。
        """
        self._ft_has = self.combine_ft_has(include_futures=self.trading_mode == TradingMode.FUTURES)

        if exchange_conf.get("_ft_has_params"):
            self._ft_has = deep_merge_dicts(exchange_conf.get("_ft_has_params"), self._ft_has)
            logger.info("Overriding exchange._ft_has with config params, result: %s", self._ft_has)

    def get_option(self, param: str, default: Any | None = None) -> Any:
        """
        Get parameter value from _ft_has
        从_ft_has获取参数值
        """
        return self._ft_has.get(param, default)

    def exchange_has(self, endpoint: str) -> bool:
        """
        Checks if exchange implements a specific API endpoint.
        检查交换是否实现特定的 API 端点。
        Wrapper around ccxt 'has' attribute
        ccxt 'has' 属性的包装
        :param endpoint: Name of endpoint (e.g. 'fetchOHLCV', 'fetchTickers')
        中文：:param endpoint: 端点名称（例如 'fetchOHLCV'、'fetchTickers'）
        :return: bool
        中文：:返回: 布尔值
        """
        if endpoint in self._ft_has.get("exchange_has_overrides", {}):
            return self._ft_has["exchange_has_overrides"][endpoint]
        return endpoint in self._api_async.has and self._api_async.has[endpoint]

    def features(
        self, market_type: Literal["spot", "futures"], endpoint, attribute, default: T
    ) -> T:
        """
        Returns the exchange features for the given markettype
        返回给定市场类型的交易所特征
        https://docs.ccxt.com/#/README?id=features
        https://docs.ccxt.com/#/README?id=features
        attributes are in a nested dict, with spot and swap.linear
        属性位于嵌套字典中，带有 spot 和 swap.linear
        e.g. spot.fetchOHLCV.limit
        例如Spot.fetchOHLCV.limit
             swap.linear.fetchOHLCV.limit
             交换.线性.fetchOHLCV.限制
        """
        feat = (
            self._api_async.features.get("spot", {})
            if market_type == "spot"
            else self._api_async.features.get("swap", {}).get("linear", {})
        )

        return feat.get(endpoint, {}).get(attribute, default)

    def get_precision_amount(self, pair: str) -> float | None:
        """
        Returns the amount precision of the exchange.
        返回交易所的金额精度。
        :param pair: Pair to get precision for
        中文：：参数对：配对以获得精度
        :return: precision for amount or None. Must be used in combination with precisionMode
        中文：:return: 金额精度或无。必须与 precisionMode 结合使用
        """
        return self.markets.get(pair, {}).get("precision", {}).get("amount", None)

    def get_precision_price(self, pair: str) -> float | None:
        """
        Returns the price precision of the exchange.
        返回交易所的价格精度。
        :param pair: Pair to get precision for
        中文：：参数对：配对以获得精度
        :return: precision for price or None. Must be used in combination with precisionMode
        中文：:return: 价格精度或无。必须与 precisionMode 结合使用
        """
        return self.markets.get(pair, {}).get("precision", {}).get("price", None)

    def amount_to_precision(self, pair: str, amount: float) -> float:
        """
        Returns the amount to buy or sell to a precision the Exchange accepts
        将买入或卖出的金额返回到交易所接受的精度

        """
        return amount_to_precision(amount, self.get_precision_amount(pair), self.precisionMode)

    def price_to_precision(self, pair: str, price: float, *, rounding_mode: int = ROUND) -> float:
        """
        Returns the price rounded to the precision the Exchange accepts.
        返回四舍五入到交易所接受的精度的价格。
        The default price_rounding_mode in conf is ROUND.
        conf中默认的price_rounding_mode是ROUND。
        For stoploss calculations, must use ROUND_UP for longs, and ROUND_DOWN for shorts.
        对于止损计算，多头必须使用 ROUND_UP，空头必须使用 ROUND_DOWN。
        """
        return price_to_precision(
            price,
            self.get_precision_price(pair),
            self.precision_mode_price,
            rounding_mode=rounding_mode,
        )

    def price_get_one_pip(self, pair: str, price: float) -> float:
        """
        Gets the "1 pip" value for this pair.
        获取该货币对的“1 点”值。
        Used in PriceFilter to calculate the 1pip movements.
        在 PriceFilter 中用于计算 1 点变动。
        """
        precision = self.markets[pair]["precision"]["price"]
        if self.precisionMode == TICK_SIZE:
            return precision
        else:
            return 1 / pow(10, precision)

    def get_min_pair_stake_amount(
        self, pair: str, price: float, stoploss: float, leverage: float = 1.0
    ) -> float | None:
        return self._get_stake_amount_limit(pair, price, stoploss, "min", leverage)

    def get_max_pair_stake_amount(self, pair: str, price: float, leverage: float = 1.0) -> float:
        max_stake_amount = self._get_stake_amount_limit(pair, price, 0.0, "max", leverage)
        if max_stake_amount is None:
            # * Should never be executed
            # * 永远不应该被执行
            raise OperationalException(
                f"{self.name}.get_max_pair_stake_amount should never set max_stake_amount to None"
            )
        return max_stake_amount

    def _get_stake_amount_limit(
        self,
        pair: str,
        price: float,
        stoploss: float,
        limit: Literal["min", "max"],
        leverage: float = 1.0,
    ) -> float | None:
        isMin = limit == "min"

        try:
            market = self.markets[pair]
        except KeyError:
            raise ValueError(f"Can't get market information for symbol {pair}")

        stake_limits = []
        limits = market["limits"]
        if isMin:
            # reserve some percent defined in config (5% default) + stoploss
            # 保留配置中定义的一些百分比（默认 5%）+ 止损
            margin_reserve: float = 1.0 + self._config.get(
                "amount_reserve_percent", DEFAULT_AMOUNT_RESERVE_PERCENT
            )
            stoploss_reserve = margin_reserve / (1 - abs(stoploss)) if abs(stoploss) != 1 else 1.5
            # it should not be more than 50%
            # 不应超过 50%
            stoploss_reserve = max(min(stoploss_reserve, 1.5), 1)
        else:
            # is_max
            # 是否为最大值
            margin_reserve = 1.0
            stoploss_reserve = 1.0
            if max_from_tiers := self._get_max_notional_from_tiers(pair, leverage=leverage):
                stake_limits.append(max_from_tiers)

        if limits["cost"][limit] is not None:
            stake_limits.append(
                self._contracts_to_amount(pair, limits["cost"][limit]) * stoploss_reserve
            )

        if limits["amount"][limit] is not None:
            stake_limits.append(
                self._contracts_to_amount(pair, limits["amount"][limit]) * price * margin_reserve
            )

        if not stake_limits:
            return None if isMin else float("inf")

        # The value returned should satisfy both limits: for amount (base currency) and
        # 返回的值应满足两个限制：金额（基础货币）和
        # for cost (quote, stake currency), so max() is used here.
        # 对于成本（报价、权益货币），因此这里使用 max()。
        # See also #2575 at github.
        # 另请参阅 github 上的#2575。
        return self._get_stake_amount_considering_leverage(
            max(stake_limits) if isMin else min(stake_limits), leverage or 1.0
        )

    def _get_stake_amount_considering_leverage(self, stake_amount: float, leverage: float) -> float:
        """
        Takes the minimum stake amount for a pair with no leverage and returns the minimum
        获取无杠杆货币对的最低投注金额并返回最低金额
        stake amount when leverage is considered
        考虑杠杆时的本金金额
        :param stake_amount: The stake amount for a pair before leverage is considered
        中文：:param shot_amount: 考虑杠杆之前一对的赌注金额
        :param leverage: The amount of leverage being used on the current trade
        中文：:param lever: 当前交易使用的杠杆金额
        """
        return stake_amount / leverage

    # Dry-run methods
    # 试运行方法

    def create_dry_run_order(
        self,
        pair: str,
        ordertype: str,
        side: BuySell,
        amount: float,
        rate: float,
        leverage: float,
        params: dict | None = None,
        stop_loss: bool = False,
        stop_price: float | None = None,
    ) -> CcxtOrder:
        now = dt_now()
        order_id = f"dry_run_{side}_{pair}_{now.timestamp()}"
        # Rounding here must respect to contract sizes
        # 此处四舍五入必须考虑合约规模
        _amount = self._contracts_to_amount(
            pair, self.amount_to_precision(pair, self._amount_to_contracts(pair, amount))
        )
        dry_order: CcxtOrder = {
            "id": order_id,
            "symbol": pair,
            "price": rate,
            "average": rate,
            "amount": _amount,
            "cost": _amount * rate,
            "type": ordertype,
            "side": side,
            "filled": 0,
            "remaining": _amount,
            "datetime": now.strftime("%Y-%m-%dT%H:%M:%S.%fZ"),
            "timestamp": dt_ts(now),
            "status": "open",
            "fee": None,
            "info": {},
        }
        if stop_loss:
            dry_order["info"] = {"stopPrice": dry_order["price"]}
            dry_order[self._ft_has["stop_price_prop"]] = stop_price or dry_order["price"]
            # Workaround to avoid filling stoploss orders immediately
            # 避免立即执行止损订单的解决方法
            dry_order["ft_order_type"] = "stoploss"
        orderbook: OrderBook | None = None
        if self.exchange_has("fetchL2OrderBook"):
            orderbook = self.fetch_l2_order_book(pair, 20)
        if ordertype == "limit" and orderbook:
            # Allow a 1% price difference
            # 允许1%的差价
            allowed_diff = 0.01
            if self._dry_is_price_crossed(pair, side, rate, orderbook, allowed_diff):
                logger.info(
                    f"Converted order {pair} to market order due to price {rate} crossing spread "
                    f"by more than {allowed_diff:.2%}."
                )
                dry_order["type"] = "market"

        if dry_order["type"] == "market" and not dry_order.get("ft_order_type"):
            # Update market order pricing
            # 更新市价订单定价
            slippage = 0.05
            worst_rate = rate * ((1 + slippage) if side == "buy" else (1 - slippage))
            average = self.get_dry_market_fill_price(
                pair, side, amount, rate, worst_rate, orderbook
            )
            dry_order.update(
                {
                    "average": average,
                    "filled": _amount,
                    "remaining": 0.0,
                    "status": "closed",
                    "cost": (_amount * average),
                }
            )
            # market orders will always incurr taker fees
            # 市价订单总是会产生接受者费用
            dry_order = self.add_dry_order_fee(pair, dry_order, "taker")

        dry_order = self.check_dry_limit_order_filled(
            dry_order, immediate=True, orderbook=orderbook
        )

        self._dry_run_open_orders[dry_order["id"]] = dry_order
        # Copy order and close it - so the returned order is open unless it's a market order
        # 复制订单并关闭它 - 因此返回的订单是开放的，除非它是市价订单
        return dry_order

    def add_dry_order_fee(
        self,
        pair: str,
        dry_order: CcxtOrder,
        taker_or_maker: MakerTaker,
    ) -> CcxtOrder:
        fee = self.get_fee(pair, taker_or_maker=taker_or_maker)
        dry_order.update(
            {
                "fee": {
                    "currency": self.get_pair_quote_currency(pair),
                    "cost": dry_order["cost"] * fee,
                    "rate": fee,
                }
            }
        )
        return dry_order

    def get_dry_market_fill_price(
        self,
        pair: str,
        side: str,
        amount: float,
        rate: float,
        worst_rate: float,
        orderbook: OrderBook | None,
    ) -> float:
        """
        Get the market order fill price based on orderbook interpolation
        根据订单簿插值获取市价订单成交价格
        """
        if self.exchange_has("fetchL2OrderBook"):
            if not orderbook:
                orderbook = self.fetch_l2_order_book(pair, 20)
            ob_type: OBLiteral = "asks" if side == "buy" else "bids"

            remaining_amount = amount
            filled_value = 0.0
            book_entry_price = 0.0
            for book_entry in orderbook[ob_type]:
                book_entry_price = book_entry[0]
                book_entry_coin_volume = book_entry[1]
                if remaining_amount > 0:
                    if remaining_amount < book_entry_coin_volume:
                        # Orderbook at this slot bigger than remaining amount
                        # 此时段的订单簿大于剩余数量
                        filled_value += remaining_amount * book_entry_price
                        break
                    else:
                        filled_value += book_entry_coin_volume * book_entry_price
                    remaining_amount -= book_entry_coin_volume
                else:
                    break
            else:
                # If remaining_amount wasn't consumed completely (break was not called)
                # 如果剩余量没有完全消耗（没有调用break）
                filled_value += remaining_amount * book_entry_price
            forecast_avg_filled_price = max(filled_value, 0) / amount
            # Limit max. slippage to specified value
            # 限制最大值滑移至指定值
            if side == "buy":
                forecast_avg_filled_price = min(forecast_avg_filled_price, worst_rate)

            else:
                forecast_avg_filled_price = max(forecast_avg_filled_price, worst_rate)
            return self.price_to_precision(pair, forecast_avg_filled_price)

        return rate

    def _dry_is_price_crossed(
        self,
        pair: str,
        side: str,
        limit: float,
        orderbook: OrderBook | None = None,
        offset: float = 0.0,
        is_stop: bool = False,
    ) -> bool:
        if not self.exchange_has("fetchL2OrderBook"):
            # True unless checking a stoploss order
            # 正确，除非检查止损单
            return not is_stop
        if not orderbook:
            orderbook = self.fetch_l2_order_book(pair, 1)
        try:
            if (side == "buy" and not is_stop) or (side == "sell" and is_stop):
                price = orderbook["asks"][0][0]
                if limit * (1 - offset) >= price:
                    return True
            else:
                price = orderbook["bids"][0][0]
                if limit * (1 + offset) <= price:
                    return True
        except IndexError:
            # Ignore empty orderbooks when filling - can be filled with the next iteration.
            # 填充时忽略空订单簿 - 可以在下一次迭代中填充。
            pass
        return False

    def check_dry_limit_order_filled(
        self, order: CcxtOrder, immediate: bool = False, orderbook: OrderBook | None = None
    ) -> CcxtOrder:
        """
        Check dry-run limit order fill and update fee (if it filled).
        检查试运行限价订单填写和更新费用（如果已填写）。
        """
        if order["status"] != "closed" and order.get("ft_order_type") == "stoploss":
            pair = order["symbol"]
            if not orderbook and self.exchange_has("fetchL2OrderBook"):
                orderbook = self.fetch_l2_order_book(pair, 20)
            price = safe_value_fallback(order, self._ft_has["stop_price_prop"], "price")
            crossed = self._dry_is_price_crossed(
                pair, order["side"], price, orderbook, is_stop=True
            )
            if crossed:
                average = self.get_dry_market_fill_price(
                    pair,
                    order["side"],
                    order["amount"],
                    price,
                    worst_rate=order["price"],
                    orderbook=orderbook,
                )
                order.update(
                    {
                        "status": "closed",
                        "filled": order["amount"],
                        "remaining": 0,
                        "average": average,
                        "cost": order["amount"] * average,
                    }
                )
                self.add_dry_order_fee(
                    pair,
                    order,
                    "taker" if immediate else "maker",
                )
            return order
        if (
            order["status"] != "closed"
            and order["type"] in ["limit"]
            and not order.get("ft_order_type")
        ):
            pair = order["symbol"]
            if self._dry_is_price_crossed(pair, order["side"], order["price"], orderbook):
                order.update(
                    {
                        "status": "closed",
                        "filled": order["amount"],
                        "remaining": 0,
                    }
                )

                self.add_dry_order_fee(
                    pair,
                    order,
                    "taker" if immediate else "maker",
                )

        return order

    def fetch_dry_run_order(self, order_id: str) -> CcxtOrder:
        """
        Return dry-run order
        返回试运行订单
        Only call if running in dry-run mode.
        仅在空运行模式下运行时才调用。
        """
        try:
            order = self._dry_run_open_orders[order_id]
            order = self.check_dry_limit_order_filled(order)
            return order
        except KeyError as e:
            from freqtrade.persistence import Order

            order_obj = Order.order_by_id(order_id)
            if order_obj:
                order = order_obj.to_ccxt_object(self._ft_has["stop_price_prop"])
                order = self.check_dry_limit_order_filled(order)
                self._dry_run_open_orders[order_id] = order
                return order
            # Gracefully handle errors with dry-run orders.
            # 通过空运行订单优雅地处理错误。
            raise InvalidOrderException(
                f"Tried to get an invalid dry-run-order (id: {order_id}). Message: {e}"
            ) from e

    # Order handling
    # 订单处理

    def _lev_prep(self, pair: str, leverage: float, side: BuySell, accept_fail: bool = False):
        if self.trading_mode != TradingMode.SPOT:
            self.set_margin_mode(pair, self.margin_mode, accept_fail)
            self._set_leverage(leverage, pair, accept_fail)

    def _get_params(
        self,
        side: BuySell,
        ordertype: str,
        leverage: float,
        reduceOnly: bool,
        time_in_force: str = "GTC",
    ) -> dict:
        params = self._params.copy()
        if time_in_force != "GTC" and ordertype != "market":
            params.update({"timeInForce": time_in_force.upper()})
        if reduceOnly:
            params.update({"reduceOnly": True})
        return params

    def _order_needs_price(self, side: BuySell, ordertype: str) -> bool:
        return (
            ordertype != "market"
            or (side == "buy" and self._api.options.get("createMarketBuyOrderRequiresPrice", False))
            or self._ft_has.get("marketOrderRequiresPrice", False)
        )

    def create_order(
        self,
        *,
        pair: str,
        ordertype: str,
        side: BuySell,
        amount: float,
        rate: float,
        leverage: float,
        time_in_force: str = "GTC",
        reduceOnly: bool = False,
        initial_order: bool = True,
    ) -> CcxtOrder:
        if self._config["dry_run"]:
            dry_order = self.create_dry_run_order(
                pair, ordertype, side, amount, self.price_to_precision(pair, rate), leverage
            )
            return dry_order

        params = self._get_params(side, ordertype, leverage, reduceOnly, time_in_force)

        try:
            # Set the precision for amount and price(rate) as accepted by the exchange
            # 设置交易所接受的金额和价格（费率）的精度
            amount = self.amount_to_precision(pair, self._amount_to_contracts(pair, amount))
            needs_price = self._order_needs_price(side, ordertype)
            rate_for_order = self.price_to_precision(pair, rate) if needs_price else None

            if not reduceOnly:
                self._lev_prep(pair, leverage, side, accept_fail=not initial_order)

            order = self._api.create_order(
                pair,
                ordertype,
                side,
                amount,
                rate_for_order,
                params,
            )
            if order.get("status") is None:
                # Map empty status to open.
                # 映射空状态以打开。
                order["status"] = "open"

            if order.get("type") is None:
                order["type"] = ordertype

            self._log_exchange_response("create_order", order)
            order = self._order_contracts_to_amount(order)
            return order

        except ccxt.InsufficientFunds as e:
            raise InsufficientFundsError(
                f"Insufficient funds to create {ordertype} {side} order on market {pair}. "
                f"Tried to {side} amount {amount} at rate {rate}."
                f"Message: {e}"
            ) from e
        except ccxt.InvalidOrder as e:
            raise InvalidOrderException(
                f"Could not create {ordertype} {side} order on market {pair}. "
                f"Tried to {side} amount {amount} at rate {rate}. "
                f"Message: {e}"
            ) from e
        except ccxt.DDoSProtection as e:
            raise DDosProtection(e) from e
        except (ccxt.OperationFailed, ccxt.ExchangeError) as e:
            raise TemporaryError(
                f"Could not place {side} order due to {e.__class__.__name__}. Message: {e}"
            ) from e
        except ccxt.BaseError as e:
            raise OperationalException(e) from e

    def stoploss_adjust(self, stop_loss: float, order: CcxtOrder, side: str) -> bool:
        """
        Verify stop_loss against stoploss-order value (limit or price)
        对照止损订单值（限价或价格）验证 stop_loss
        Returns True if adjustment is necessary.
        如果需要调整则返回 True。
        """
        if not self._ft_has.get("stoploss_on_exchange"):
            raise OperationalException(f"stoploss is not implemented for {self.name}.")
        price_param = self._ft_has["stop_price_prop"]
        return order.get(price_param, None) is None or (
            (side == "sell" and stop_loss > float(order[price_param]))
            or (side == "buy" and stop_loss < float(order[price_param]))
        )

    def _get_stop_order_type(self, user_order_type) -> tuple[str, str]:
        available_order_Types: dict[str, str] = self._ft_has["stoploss_order_types"]

        if user_order_type in available_order_Types.keys():
            ordertype = available_order_Types[user_order_type]
        else:
            # Otherwise pick only one available
            # 否则只选择一个可用的
            ordertype = next(iter(available_order_Types.values()))
            user_order_type = next(iter(available_order_Types.keys()))
        return ordertype, user_order_type

    def _get_stop_limit_rate(self, stop_price: float, order_types: dict, side: str) -> float:
        # Limit price threshold: As limit price should always be below stop-price
        # 限价阈值：限价应始终低于止损价
        limit_price_pct = order_types.get("stoploss_on_exchange_limit_ratio", 0.99)
        if side == "sell":
            limit_rate = stop_price * limit_price_pct
        else:
            limit_rate = stop_price * (2 - limit_price_pct)

        bad_stop_price = (stop_price < limit_rate) if side == "sell" else (stop_price > limit_rate)
        # Ensure rate is less than stop price
        # 确保价格低于止损价
        if bad_stop_price:
            # This can for example happen if the stop / liquidation price is set to 0
            # 例如，如果止损/强平价格设置为 0，就会发生这种情况
            # Which is possible if a market-order closes right away.
            # 如果市价订单立即关闭，这是可能的。
            # The InvalidOrderException will bubble up to exit_positions, where it will be
            # InvalidOrderException 将冒泡至 exit_positions，即
            # handled gracefully.
            # 优雅地处理。
            raise InvalidOrderException(
                "In stoploss limit order, stop price should be more than limit price. "
                f"Stop price: {stop_price}, Limit price: {limit_rate}, "
                f"Limit Price pct: {limit_price_pct}"
            )
        return limit_rate

    def _get_stop_params(self, side: BuySell, ordertype: str, stop_price: float) -> dict:
        params = self._params.copy()
        # Verify if stopPrice works for your exchange, else configure stop_price_param
        # 验证 stopPrice 是否适用于您的交易所，否则配置 stop_price_param
        params.update({self._ft_has["stop_price_param"]: stop_price})
        return params

    @retrier(retries=0)
    def create_stoploss(
        self,
        pair: str,
        amount: float,
        stop_price: float,
        order_types: dict,
        side: BuySell,
        leverage: float,
    ) -> CcxtOrder:
        """
        creates a stoploss order.
        创建止损单。
        requires `_ft_has['stoploss_order_types']` to be set as a dict mapping limit and market
        需要将 `_ft_has['stoploss_order_types']` 设置为映射限制和市场的字典
            to the corresponding exchange type.
            到相应的交换类型。

        The precise ordertype is determined by the order_types dict or exchange default.
        精确的订单类型由 order_types 字典或交易所默认值确定。

        The exception below should never raise, since we disallow
        下面的异常永远不应该引发，因为我们不允许
        starting the bot in validate_ordertypes()
        在 validate_ordertypes() 中启动机器人

        This may work with a limited number of other exchanges, but correct working
        这可能适用于有限数量的其他交易所，但正确的工作
            needs to be tested individually.
            需要单独测试。
        WARNING: setting `stoploss_on_exchange` to True will NOT auto-enable stoploss on exchange.
        警告：将 `stoploss_on_exchange` 设置为 True 不会自动启用交易所止损。
            `stoploss_adjust` must still be implemented for this to work.
            仍必须实施“stoploss_adjust”才能使其发挥作用。
        """
        if not self._ft_has["stoploss_on_exchange"]:
            raise OperationalException(f"stoploss is not implemented for {self.name}.")

        user_order_type = order_types.get("stoploss", "market")
        ordertype, user_order_type = self._get_stop_order_type(user_order_type)
        round_mode = ROUND_DOWN if side == "buy" else ROUND_UP
        stop_price_norm = self.price_to_precision(pair, stop_price, rounding_mode=round_mode)
        limit_rate = None
        if user_order_type == "limit":
            limit_rate = self._get_stop_limit_rate(stop_price, order_types, side)
            limit_rate = self.price_to_precision(pair, limit_rate, rounding_mode=round_mode)

        if self._config["dry_run"]:
            dry_order = self.create_dry_run_order(
                pair,
                ordertype,
                side,
                amount,
                limit_rate or stop_price_norm,
                stop_loss=True,
                stop_price=stop_price_norm,
                leverage=leverage,
            )
            return dry_order

        try:
            params = self._get_stop_params(
                side=side, ordertype=ordertype, stop_price=stop_price_norm
            )
            if self.trading_mode == TradingMode.FUTURES:
                params["reduceOnly"] = True
                if "stoploss_price_type" in order_types and "stop_price_type_field" in self._ft_has:
                    price_type = self._ft_has["stop_price_type_value_mapping"][
                        order_types.get("stoploss_price_type", PriceType.LAST)
                    ]
                    params[self._ft_has["stop_price_type_field"]] = price_type

            amount = self.amount_to_precision(pair, self._amount_to_contracts(pair, amount))

            self._lev_prep(pair, leverage, side, accept_fail=True)
            order = self._api.create_order(
                symbol=pair,
                type=ordertype,
                side=side,
                amount=amount,
                price=limit_rate,
                params=params,
            )
            self._log_exchange_response("create_stoploss_order", order)
            order = self._order_contracts_to_amount(order)
            logger.info(
                f"stoploss {user_order_type} order added for {pair}. "
                f"stop price: {stop_price}. limit: {limit_rate}"
            )
            return order
        except ccxt.InsufficientFunds as e:
            raise InsufficientFundsError(
                f"Insufficient funds to create {ordertype} {side} order on market {pair}. "
                f"Tried to {side} amount {amount} at rate {limit_rate} with "
                f"stop-price {stop_price_norm}. Message: {e}"
            ) from e
        except (ccxt.InvalidOrder, ccxt.BadRequest, ccxt.OperationRejected) as e:
            # Errors:
            # 错误：
            # `Order would trigger immediately.`
            # “订单将立即触发。”
            raise InvalidOrderException(
                f"Could not create {ordertype} {side} order on market {pair}. "
                f"Tried to {side} amount {amount} at rate {limit_rate} with "
                f"stop-price {stop_price_norm}. Message: {e}"
            ) from e
        except ccxt.DDoSProtection as e:
            raise DDosProtection(e) from e
        except (ccxt.OperationFailed, ccxt.ExchangeError) as e:
            raise TemporaryError(
                f"Could not place stoploss order due to {e.__class__.__name__}. Message: {e}"
            ) from e
        except ccxt.BaseError as e:
            raise OperationalException(e) from e

    def fetch_order_emulated(self, order_id: str, pair: str, params: dict) -> CcxtOrder:
        """
        Emulated fetch_order if the exchange doesn't support fetch_order, but requires separate
        如果交易所不支持 fetch_order，但需要单独的，则模拟 fetch_order
        calls for open and closed orders.
        要求开放和关闭订单。
        """
        try:
            order = self._api.fetch_open_order(order_id, pair, params=params)
            self._log_exchange_response("fetch_open_order", order)
            order = self._order_contracts_to_amount(order)
            return order
        except ccxt.OrderNotFound:
            try:
                order = self._api.fetch_closed_order(order_id, pair, params=params)
                self._log_exchange_response("fetch_closed_order", order)
                order = self._order_contracts_to_amount(order)
                return order
            except ccxt.OrderNotFound as e:
                raise RetryableOrderError(
                    f"Order not found (pair: {pair} id: {order_id}). Message: {e}"
                ) from e
        except ccxt.InvalidOrder as e:
            raise InvalidOrderException(
                f"Tried to get an invalid order (pair: {pair} id: {order_id}). Message: {e}"
            ) from e
        except ccxt.DDoSProtection as e:
            raise DDosProtection(e) from e
        except (ccxt.OperationFailed, ccxt.ExchangeError) as e:
            raise TemporaryError(
                f"Could not get order due to {e.__class__.__name__}. Message: {e}"
            ) from e
        except ccxt.BaseError as e:
            raise OperationalException(e) from e

    @retrier(retries=API_FETCH_ORDER_RETRY_COUNT)
    def fetch_order(self, order_id: str, pair: str, params: dict | None = None) -> CcxtOrder:
        if self._config["dry_run"]:
            return self.fetch_dry_run_order(order_id)
        if params is None:
            params = {}
        try:
            if not self.exchange_has("fetchOrder"):
                return self.fetch_order_emulated(order_id, pair, params)
            order = self._api.fetch_order(order_id, pair, params=params)
            self._log_exchange_response("fetch_order", order)
            order = self._order_contracts_to_amount(order)
            return order
        except ccxt.OrderNotFound as e:
            raise RetryableOrderError(
                f"Order not found (pair: {pair} id: {order_id}). Message: {e}"
            ) from e
        except ccxt.InvalidOrder as e:
            raise InvalidOrderException(
                f"Tried to get an invalid order (pair: {pair} id: {order_id}). Message: {e}"
            ) from e
        except ccxt.DDoSProtection as e:
            raise DDosProtection(e) from e
        except (ccxt.OperationFailed, ccxt.ExchangeError) as e:
            raise TemporaryError(
                f"Could not get order due to {e.__class__.__name__}. Message: {e}"
            ) from e
        except ccxt.BaseError as e:
            raise OperationalException(e) from e

    def fetch_stoploss_order(
        self, order_id: str, pair: str, params: dict | None = None
    ) -> CcxtOrder:
        if self.get_option("stoploss_query_requires_stop_flag"):
            params = params or {}
            params["stop"] = True
        order = self.fetch_order(order_id, pair, params)
        val = self.get_option("stoploss_algo_order_info_id")
        if val and order.get("status", "open") == "closed":
            if new_orderid := order.get("info", {}).get(val):
                # Fetch real order, which was placed by the algo order.
                # 获取由算法订单下达的真实订单。
                actual_order = self.fetch_order(order_id=new_orderid, pair=pair, params=None)
                actual_order["id_stop"] = actual_order["id"]
                actual_order["id"] = order_id
                actual_order["type"] = "stoploss"
                actual_order["stopPrice"] = order.get("stopPrice")
                actual_order["status_stop"] = "triggered"

                return actual_order

        return order

    def fetch_order_or_stoploss_order(
        self, order_id: str, pair: str, stoploss_order: bool = False
    ) -> CcxtOrder:
        """
        Simple wrapper calling either fetch_order or fetch_stoploss_order depending on
        调用 fetch_order 或 fetch_stoploss_order 的简单包装器，具体取决于
        the stoploss_order parameter
        stoploss_order 参数
        :param order_id: OrderId to fetch order
        中文：:param order_id: 获取订单的 OrderId
        :param pair: Pair corresponding to order_id
        中文：:parampair: order_id对应的Pair
        :param stoploss_order: If true, uses fetch_stoploss_order, otherwise fetch_order.
        中文：:param stoploss_order: 如果为 true，则使用 fetch_stoploss_order，否则使用 fetch_order。
        """
        if stoploss_order:
            return self.fetch_stoploss_order(order_id, pair)
        return self.fetch_order(order_id, pair)

    def check_order_canceled_empty(self, order: CcxtOrder) -> bool:
        """
        Verify if an order has been cancelled without being partially filled
        验证订单是否已在未部分履行的情况下被取消
        :param order: Order dict as returned from fetch_order()
        中文：:param order: 从 fetch_order() 返回的订单字典
        :return: True if order has been cancelled without being filled, False otherwise.
        中文：:return: 如果订单在未成交的情况下被取消，则为 True，否则为 False。
        """
        return order.get("status") in NON_OPEN_EXCHANGE_STATES and order.get("filled") == 0.0

    @retrier
    def cancel_order(self, order_id: str, pair: str, params: dict | None = None) -> dict[str, Any]:
        if self._config["dry_run"]:
            try:
                order = self.fetch_dry_run_order(order_id)

                order.update({"status": "canceled", "filled": 0.0, "remaining": order["amount"]})
                return order
            except InvalidOrderException:
                return {}

        if params is None:
            params = {}
        try:
            order = self._api.cancel_order(order_id, pair, params=params)
            self._log_exchange_response("cancel_order", order)
            order = self._order_contracts_to_amount(order)
            return order
        except ccxt.InvalidOrder as e:
            raise InvalidOrderException(f"Could not cancel order. Message: {e}") from e
        except ccxt.DDoSProtection as e:
            raise DDosProtection(e) from e
        except (ccxt.OperationFailed, ccxt.ExchangeError) as e:
            raise TemporaryError(
                f"Could not cancel order due to {e.__class__.__name__}. Message: {e}"
            ) from e
        except ccxt.BaseError as e:
            raise OperationalException(e) from e

    def cancel_stoploss_order(self, order_id: str, pair: str, params: dict | None = None) -> dict:
        if self.get_option("stoploss_query_requires_stop_flag"):
            params = params or {}
            params["stop"] = True
        return self.cancel_order(order_id, pair, params)

    def is_cancel_order_result_suitable(self, corder) -> TypeGuard[CcxtOrder]:
        if not isinstance(corder, dict):
            return False

        required = ("fee", "status", "amount")
        return all(corder.get(k, None) is not None for k in required)

    def cancel_order_with_result(self, order_id: str, pair: str, amount: float) -> CcxtOrder:
        """
        Cancel order returning a result.
        取消订单返回结果。
        Creates a fake result if cancel order returns a non-usable result
        如果取消订单返回不可用的结果，则创建假结果
        and fetch_order does not work (certain exchanges don't return cancelled orders)
        并且 fetch_order 不起作用（某些交易所不会返回已取消的订单）
        :param order_id: Orderid to cancel
        中文：:param order_id: 取消订单id
        :param pair: Pair corresponding to order_id
        中文：:parampair: order_id对应的Pair
        :param amount: Amount to use for fake response
        中文：:param amount: 用于虚假响应的数量
        :return: Result from either cancel_order if usable, or fetch_order
        中文：:return: 来自cancel_order（如果可用）或fetch_order的结果
        """
        try:
            corder = self.cancel_order(order_id, pair)
            if self.is_cancel_order_result_suitable(corder):
                return corder
        except InvalidOrderException:
            logger.warning(f"Could not cancel order {order_id} for {pair}.")
        try:
            order = self.fetch_order(order_id, pair)
        except InvalidOrderException:
            logger.warning(f"Could not fetch cancelled order {order_id}.")
            order = {
                "id": order_id,
                "status": "canceled",
                "amount": amount,
                "filled": 0.0,
                "fee": {},
                "info": {},
            }

        return order

    def cancel_stoploss_order_with_result(
        self, order_id: str, pair: str, amount: float
    ) -> CcxtOrder:
        """
        Cancel stoploss order returning a result.
        取消止损订单返回结果。
        Creates a fake result if cancel order returns a non-usable result
        如果取消订单返回不可用的结果，则创建假结果
        and fetch_order does not work (certain exchanges don't return cancelled orders)
        并且 fetch_order 不起作用（某些交易所不会返回已取消的订单）
        :param order_id: stoploss-order-id to cancel
        中文：:param order_id: 取消的止损订单 ID
        :param pair: Pair corresponding to order_id
        中文：:parampair: order_id对应的Pair
        :param amount: Amount to use for fake response
        中文：:param amount: 用于虚假响应的数量
        :return: Result from either cancel_order if usable, or fetch_order
        中文：:return: 来自cancel_order（如果可用）或fetch_order的结果
        """
        corder = self.cancel_stoploss_order(order_id, pair)
        if self.is_cancel_order_result_suitable(corder):
            return corder
        try:
            order = self.fetch_stoploss_order(order_id, pair)
        except InvalidOrderException:
            logger.warning(f"Could not fetch cancelled stoploss order {order_id}.")
            order = {"id": order_id, "fee": {}, "status": "canceled", "amount": amount, "info": {}}

        return order

    @retrier
    def get_balances(self, params: dict | None = None) -> CcxtBalances:
        try:
            balances = self._api.fetch_balance(params or {})
            # Remove additional info from ccxt results
            # 从 ccxt 结果中删除附加信息
            balances.pop("info", None)
            balances.pop("free", None)
            balances.pop("total", None)
            balances.pop("used", None)

            self._log_exchange_response("fetch_balance", balances, add_info=params)
            return balances
        except ccxt.DDoSProtection as e:
            raise DDosProtection(e) from e
        except (ccxt.OperationFailed, ccxt.ExchangeError) as e:
            raise TemporaryError(
                f"Could not get balance due to {e.__class__.__name__}. Message: {e}"
            ) from e
        except ccxt.BaseError as e:
            raise OperationalException(e) from e

    @retrier
    def fetch_positions(
        self, pair: str | None = None, params: dict | None = None
    ) -> list[CcxtPosition]:
        """
        Fetch positions from the exchange.
        从交易所获取头寸。
        If no pair is given, all positions are returned.
        如果没有给出对，则返回所有位置。
        :param pair: Pair for the query
        中文：:parampair: 查询的配对
        """
        if self._config["dry_run"] or self.trading_mode != TradingMode.FUTURES:
            return []
        try:
            symbols = None
            if pair:
                symbols = [pair]
            positions: list[CcxtPosition] = self._api.fetch_positions(symbols, params=params or {})
            self._log_exchange_response("fetch_positions", positions)
            return positions
        except ccxt.DDoSProtection as e:
            raise DDosProtection(e) from e
        except (ccxt.OperationFailed, ccxt.ExchangeError) as e:
            raise TemporaryError(
                f"Could not get positions due to {e.__class__.__name__}. Message: {e}"
            ) from e
        except ccxt.BaseError as e:
            raise OperationalException(e) from e

    def _fetch_orders_emulate(self, pair: str, since_ms: int) -> list[CcxtOrder]:
        orders = []
        if self.exchange_has("fetchClosedOrders"):
            orders = self._api.fetch_closed_orders(pair, since=since_ms)
            if self.exchange_has("fetchOpenOrders"):
                orders_open = self._api.fetch_open_orders(pair, since=since_ms)
                orders.extend(orders_open)
        return orders

    @retrier(retries=0)
    def _fetch_orders(
        self, pair: str, since: datetime, params: dict | None = None
    ) -> list[CcxtOrder]:
        """
        Fetch all orders for a pair "since"
        获取“自”以来一对的所有订单
        :param pair: Pair for the query
        中文：:parampair: 查询的配对
        :param since: Starting time for the query
        中文：:paramsince: 查询的开始时间
        """
        if self._config["dry_run"]:
            return []

        try:
            since_ms = int((since.timestamp() - 10) * 1000)

            if self.exchange_has("fetchOrders"):
                if not params:
                    params = {}
                try:
                    orders: list[CcxtOrder] = self._api.fetch_orders(
                        pair, since=since_ms, params=params
                    )
                except ccxt.NotSupported:
                    # Some exchanges don't support fetchOrders
                    # 某些交易所不支持 fetchOrders
                    # attempt to fetch open and closed orders separately
                    # 尝试分别获取未结订单和已结订单
                    orders = self._fetch_orders_emulate(pair, since_ms)
            else:
                orders = self._fetch_orders_emulate(pair, since_ms)
            self._log_exchange_response("fetch_orders", orders)
            orders = [self._order_contracts_to_amount(o) for o in orders]
            return orders
        except ccxt.DDoSProtection as e:
            raise DDosProtection(e) from e
        except (ccxt.OperationFailed, ccxt.ExchangeError) as e:
            raise TemporaryError(
                f"Could not fetch positions due to {e.__class__.__name__}. Message: {e}"
            ) from e
        except ccxt.BaseError as e:
            raise OperationalException(e) from e

    def fetch_orders(
        self, pair: str, since: datetime, params: dict | None = None
    ) -> list[CcxtOrder]:
        if self._config["dry_run"]:
            return []
        if (limit := self._ft_has.get("fetch_orders_limit_minutes")) is not None:
            orders = []
            while since < dt_now():
                orders += self._fetch_orders(pair, since)
                # Since with 1 minute overlap
                # 由于有 1 分钟重叠
                since = since + timedelta(minutes=limit - 1)
            # Ensure each order is unique based on order id
            # 根据订单 ID 确保每个订单都是唯一的
            orders = list({order["id"]: order for order in orders}.values())
            return orders

        else:
            return self._fetch_orders(pair, since, params=params)

    @retrier
    def fetch_trading_fees(self) -> dict[str, Any]:
        """
        Fetch user account trading fees
        获取用户账户交易费用
        Can be cached, should not update often.
        可以缓存，不应该经常更新。
        """
        if (
            self._config["dry_run"]
            or self.trading_mode != TradingMode.FUTURES
            or not self.exchange_has("fetchTradingFees")
        ):
            return {}
        try:
            trading_fees: dict[str, Any] = self._api.fetch_trading_fees()
            self._log_exchange_response("fetch_trading_fees", trading_fees)
            return trading_fees
        except ccxt.DDoSProtection as e:
            raise DDosProtection(e) from e
        except (ccxt.OperationFailed, ccxt.ExchangeError) as e:
            raise TemporaryError(
                f"Could not fetch trading fees due to {e.__class__.__name__}. Message: {e}"
            ) from e
        except ccxt.BaseError as e:
            raise OperationalException(e) from e

    @retrier
    def fetch_bids_asks(self, symbols: list[str] | None = None, *, cached: bool = False) -> dict:
        """
        :param symbols: List of symbols to fetch
        中文：:param Symbols: 要获取的符号列表
        :param cached: Allow cached result
        中文：:param cached: 允许缓存结果
        :return: fetch_bids_asks result
        中文：:return: fetch_bids_asks 结果
        """
        if not self.exchange_has("fetchBidsAsks"):
            return {}
        if cached:
            with self._cache_lock:
                tickers = self._fetch_tickers_cache.get("fetch_bids_asks")
            if tickers:
                return tickers
        try:
            tickers = self._api.fetch_bids_asks(symbols)
            with self._cache_lock:
                self._fetch_tickers_cache["fetch_bids_asks"] = tickers
            return tickers
        except ccxt.NotSupported as e:
            raise OperationalException(
                f"Exchange {self._api.name} does not support fetching bids/asks in batch. "
                f"Message: {e}"
            ) from e
        except ccxt.DDoSProtection as e:
            raise DDosProtection(e) from e
        except (ccxt.OperationFailed, ccxt.ExchangeError) as e:
            raise TemporaryError(
                f"Could not load bids/asks due to {e.__class__.__name__}. Message: {e}"
            ) from e
        except ccxt.BaseError as e:
            raise OperationalException(e) from e

    @retrier
    def get_tickers(
        self,
        symbols: list[str] | None = None,
        *,
        cached: bool = False,
        market_type: TradingMode | None = None,
    ) -> Tickers:
        """
        :param symbols: List of symbols to fetch
        中文：:param Symbols: 要获取的符号列表
        :param cached: Allow cached result
        中文：:param cached: 允许缓存结果
        :param market_type: Market type to fetch - either spot or futures.
        中文：:param market_type: 要获取的市场类型 - 现货或期货。
        :return: fetch_tickers result
        中文：:return: fetch_tickers 结果
        """
        tickers: Tickers
        if not self.exchange_has("fetchTickers"):
            return {}
        cache_key = f"fetch_tickers_{market_type}" if market_type else "fetch_tickers"
        if cached:
            with self._cache_lock:
                tickers = self._fetch_tickers_cache.get(cache_key)  # type: ignore
                # 类型：忽略
            if tickers:
                return tickers
        try:
            # Re-map futures to swap
            # 重新映射期货至互换
            market_types = {
                TradingMode.FUTURES: "swap",
            }
            params = {"type": market_types.get(market_type, market_type)} if market_type else {}
            tickers = self._api.fetch_tickers(symbols, params)
            with self._cache_lock:
                self._fetch_tickers_cache[cache_key] = tickers
            return tickers
        except ccxt.NotSupported as e:
            raise OperationalException(
                f"Exchange {self._api.name} does not support fetching tickers in batch. "
                f"Message: {e}"
            ) from e
        except ccxt.BadSymbol as e:
            logger.warning(
                f"Could not load tickers due to {e.__class__.__name__}. Message: {e} ."
                "Reloading markets."
            )
            self.reload_markets(True)
            # Re-raise exception to repeat the call.
            # 重新引发异常以重复调用。
            raise TemporaryError from e
        except ccxt.DDoSProtection as e:
            raise DDosProtection(e) from e
        except (ccxt.OperationFailed, ccxt.ExchangeError) as e:
            raise TemporaryError(
                f"Could not load tickers due to {e.__class__.__name__}. Message: {e}"
            ) from e
        except ccxt.BaseError as e:
            raise OperationalException(e) from e

    def get_proxy_coin(self) -> str:
        """
        Get the proxy coin for the given coin
        获取给定硬币的代理硬币
        Falls back to the stake currency if no proxy coin is found
        如果没有找到代理代币，则回落到质押货币
        :return: Proxy coin or stake currency
        中文：:return: 代理币或权益币
        """
        return self._config["stake_currency"]

    def get_conversion_rate(self, coin: str, currency: str, *, cached=True) -> float | None:
        """
        Quick and cached way to get conversion rate one currency to the other.
        快速且缓存的方式获取一种货币到另一种货币的兑换率。
        Can then be used as "rate * amount" to convert between currencies.
        然后可以用作“汇率*金额”在货币之间进行转换。
        :param coin: Coin to convert
        中文：:param coin: 要兑换的硬币
        :param currency: Currency to convert to
        中文：：参数货币：要转换为的货币
        :param cached: Allow cached tickers, default True
        中文：:param cached: 允许缓存股票行情，默认 True
        :returns: Conversion rate from coin to currency
        中文：:returns: 从硬币到货币的兑换率
        :raises: ExchangeErrors
        中文：：引发：交换错误
        """

        if (proxy_coin := self._ft_has["proxy_coin_mapping"].get(coin, None)) is not None:
            coin = proxy_coin
        if (proxy_currency := self._ft_has["proxy_coin_mapping"].get(currency, None)) is not None:
            currency = proxy_currency
        if coin == currency:
            return 1.0
        tickers = self.get_tickers(cached=cached)
        try:
            for pair in self.get_valid_pair_combination(coin, currency):
                ticker: Ticker | None = tickers.get(pair, None)
                if not ticker:
                    tickers_other: Tickers = self.get_tickers(
                        cached=cached,
                        market_type=(
                            TradingMode.SPOT
                            if self.trading_mode != TradingMode.SPOT
                            else TradingMode.FUTURES
                        ),
                    )
                    ticker = tickers_other.get(pair, None)
                if ticker:
                    rate: float | None = safe_value_fallback(ticker, "last", "ask", None)
                    if rate and pair.startswith(currency) and not pair.endswith(currency):
                        rate = 1.0 / rate
                    return rate
        except ValueError:
            return None
        return None

    @retrier
    def fetch_ticker(self, pair: str) -> Ticker:
        try:
            if pair not in self.markets or self.markets[pair].get("active", False) is False:
                raise ExchangeError(f"Pair {pair} not available")
            data: Ticker = self._api.fetch_ticker(pair)
            return data
        except ccxt.DDoSProtection as e:
            raise DDosProtection(e) from e
        except (ccxt.OperationFailed, ccxt.ExchangeError) as e:
            raise TemporaryError(
                f"Could not load ticker due to {e.__class__.__name__}. Message: {e}"
            ) from e
        except ccxt.BaseError as e:
            raise OperationalException(e) from e

    @retrier
    def fetch_funding_rate(self, pair: str) -> FundingRate:
        """
        Get current Funding rate from exchange.
        从交易所获取当前的资金费率。
        On Futures markets, this is the interest rate for holding a position.
        在期货市场上，这是持有头寸的利率。
        Won't work for non-futures markets
        不适用于非期货市场
        """
        try:
            if pair not in self.markets or self.markets[pair].get("active", False) is False:
                raise ExchangeError(f"Pair {pair} not available")
            return self._api.fetch_funding_rate(pair)
        except ccxt.NotSupported as e:
            raise OperationalException(
                f"Exchange {self._api.name} does not support fetching funding rate. Message: {e}"
            ) from e
        except ccxt.DDoSProtection as e:
            raise DDosProtection(e) from e
        except (ccxt.OperationFailed, ccxt.ExchangeError) as e:
            raise TemporaryError(
                f"Could not get funding rate due to {e.__class__.__name__}. Message: {e}"
            ) from e
        except ccxt.BaseError as e:
            raise OperationalException(e) from e

    @staticmethod
    def get_next_limit_in_list(
        limit: int,
        limit_range: list[int] | None,
        range_required: bool = True,
        upper_limit: int | None = None,
    ):
        """
        Get next greater value in the list.
        获取列表中下一个更大的值。
        Used by fetch_l2_order_book if the api only supports a limited range
        如果 api 仅支持有限范围，则由 fetch_l2_order_book 使用
        if both limit_range and upper_limit is provided, limit_range wins.
        如果同时提供了 limit_range 和 upper_limit，则 limit_range 获胜。
        """
        if not limit_range:
            return min(limit, upper_limit) if upper_limit else limit

        result = min([x for x in limit_range if limit <= x] + [max(limit_range)])
        if not range_required and limit > result:
            # Range is not required - we can use None as parameter.
            # 范围不是必需的 - 我们可以使用 None 作为参数。
            return None
        return result

    @retrier
    def fetch_l2_order_book(self, pair: str, limit: int = 100) -> OrderBook:
        """
        Get L2 order book from exchange.
        从交易所获取L2订单簿。
        Can be limited to a certain amount (if supported).
        可以限制在一定数量（如果支持）。
        Returns a dict in the format
        返回以下格式的字典
        {'asks': [price, volume], 'bids': [price, volume]}
        {'询问'：[价格，数量]，'出价'：[价格，数量]}
        """
        limit1 = self.get_next_limit_in_list(
            limit,
            self._ft_has["l2_limit_range"],
            self._ft_has["l2_limit_range_required"],
            self._ft_has["l2_limit_upper"],
        )
        try:
            return self._api.fetch_l2_order_book(pair, limit1)
        except ccxt.NotSupported as e:
            raise OperationalException(
                f"Exchange {self._api.name} does not support fetching order book. Message: {e}"
            ) from e
        except ccxt.DDoSProtection as e:
            raise DDosProtection(e) from e
        except (ccxt.OperationFailed, ccxt.ExchangeError) as e:
            raise TemporaryError(
                f"Could not get order book due to {e.__class__.__name__}. Message: {e}"
            ) from e
        except ccxt.BaseError as e:
            raise OperationalException(e) from e

    def _get_price_side(self, side: str, is_short: bool, conf_strategy: dict) -> BidAsk:
        price_side = conf_strategy["price_side"]

        if price_side in ("same", "other"):
            price_map = {
                ("entry", "long", "same"): "bid",
                ("entry", "long", "other"): "ask",
                ("entry", "short", "same"): "ask",
                ("entry", "short", "other"): "bid",
                ("exit", "long", "same"): "ask",
                ("exit", "long", "other"): "bid",
                ("exit", "short", "same"): "bid",
                ("exit", "short", "other"): "ask",
            }
            price_side = price_map[(side, "short" if is_short else "long", price_side)]
        return price_side

    def get_rate(
        self,
        pair: str,
        refresh: bool,
        side: EntryExit,
        is_short: bool,
        order_book: OrderBook | None = None,
        ticker: Ticker | None = None,
    ) -> float:
        """
        Calculates bid/ask target
        计算出价/要价目标
        bid rate - between current ask price and last price
        买入价 - 当前卖出价和最新价格之间
        ask rate - either using ticker bid or first bid based on orderbook
        卖价 - 使用股票出价或基于订单簿的首次出价
        or remain static in any other case since it's not updating.
        或在任何其他情况下保持静态，因为它不更新。
        :param pair: Pair to get rate for
        中文：：参数对：配对以获取费率
        :param refresh: allow cached data
        中文：:param刷新：允许缓存数据
        :param side: "buy" or "sell"
        中文：:param side: “买”或“卖”
        :return: float: Price
        中文：:return: float: 价格
        :raises PricingError if orderbook price could not be determined.
        中文：：如果无法确定订单价格，则引发 PricingError。
        """
        name = side.capitalize()
        strat_name = "entry_pricing" if side == "entry" else "exit_pricing"

        cache_rate: FtTTLCache = (
            self._entry_rate_cache if side == "entry" else self._exit_rate_cache
        )
        if not refresh:
            with self._cache_lock:
                rate = cache_rate.get(pair)
            # Check if cache has been invalidated
            # 检查缓存是否已失效
            if rate:
                logger.debug(f"Using cached {side} rate for {pair}.")
                return rate

        conf_strategy = self._config.get(strat_name, {})

        price_side = self._get_price_side(side, is_short, conf_strategy)

        if conf_strategy.get("use_order_book", False):
            order_book_top = conf_strategy.get("order_book_top", 1)
            if order_book is None:
                order_book = self.fetch_l2_order_book(pair, order_book_top)
            rate = self._get_rate_from_ob(pair, side, order_book, name, price_side, order_book_top)
        else:
            logger.debug(f"Using Last {price_side.capitalize()} / Last Price")
            if ticker is None:
                ticker = self.fetch_ticker(pair)
            rate = self._get_rate_from_ticker(side, ticker, conf_strategy, price_side)

        if rate is None:
            raise PricingError(f"{name}-Rate for {pair} was empty.")
        with self._cache_lock:
            cache_rate[pair] = rate

        return rate

    def _get_rate_from_ticker(
        self, side: EntryExit, ticker: Ticker, conf_strategy: dict[str, Any], price_side: BidAsk
    ) -> float | None:
        """
        Get rate from ticker.
        从股票行情获取汇率。
        """
        ticker_rate = ticker[price_side]
        if ticker["last"] and ticker_rate:
            if side == "entry" and ticker_rate > ticker["last"]:
                balance = conf_strategy.get("price_last_balance", 0.0)
                ticker_rate = ticker_rate + balance * (ticker["last"] - ticker_rate)
            elif side == "exit" and ticker_rate < ticker["last"]:
                balance = conf_strategy.get("price_last_balance", 0.0)
                ticker_rate = ticker_rate - balance * (ticker_rate - ticker["last"])
        rate = ticker_rate
        return rate

    def _get_rate_from_ob(
        self,
        pair: str,
        side: EntryExit,
        order_book: OrderBook,
        name: str,
        price_side: BidAsk,
        order_book_top: int,
    ) -> float:
        """
        Get rate from orderbook
        从订单簿获取汇率
        :raises: PricingError if rate could not be determined.
        中文：:raises: 如果无法确定费率，则出现 PricingError。
        """
        logger.debug("order_book %s", order_book)
        # top 1 = index 0
        # 顶部 1 = 索引 0
        try:
            obside: OBLiteral = "bids" if price_side == "bid" else "asks"
            rate = order_book[obside][order_book_top - 1][0]
        except (IndexError, KeyError) as e:
            logger.warning(
                f"{pair} - {name} Price at location {order_book_top} from orderbook "
                f"could not be determined. Orderbook: {order_book}"
            )
            raise PricingError from e
        logger.debug(
            f"{pair} - {name} price from orderbook {price_side.capitalize()}"
            f"side - top {order_book_top} order book {side} rate {rate:.8f}"
        )
        return rate

    def get_rates(self, pair: str, refresh: bool, is_short: bool) -> tuple[float, float]:
        entry_rate = None
        exit_rate = None
        if not refresh:
            with self._cache_lock:
                entry_rate = self._entry_rate_cache.get(pair)
                exit_rate = self._exit_rate_cache.get(pair)
            if entry_rate:
                logger.debug(f"Using cached buy rate for {pair}.")
            if exit_rate:
                logger.debug(f"Using cached sell rate for {pair}.")

        entry_pricing = self._config.get("entry_pricing", {})
        exit_pricing = self._config.get("exit_pricing", {})
        order_book = ticker = None
        if not entry_rate and entry_pricing.get("use_order_book", False):
            order_book_top = max(
                entry_pricing.get("order_book_top", 1), exit_pricing.get("order_book_top", 1)
            )
            order_book = self.fetch_l2_order_book(pair, order_book_top)
            entry_rate = self.get_rate(pair, refresh, "entry", is_short, order_book=order_book)
        elif not entry_rate:
            ticker = self.fetch_ticker(pair)
            entry_rate = self.get_rate(pair, refresh, "entry", is_short, ticker=ticker)
        if not exit_rate:
            exit_rate = self.get_rate(
                pair, refresh, "exit", is_short, order_book=order_book, ticker=ticker
            )
        return entry_rate, exit_rate

    # Fee handling
    # 费用处理

    @retrier
    def get_trades_for_order(
        self, order_id: str, pair: str, since: datetime, params: dict | None = None
    ) -> list:
        """
        Fetch Orders using the "fetch_my_trades" endpoint and filter them by order-id.
        使用“fetch_my_trades”端点获取订单并按订单 ID 过滤它们。
        The "since" argument passed in is coming from the database and is in UTC,
        传入的“since”参数来自数据库并且采用 UTC，
        as timezone-native datetime object.
        作为时区本机日期时间对象。
        From the python documentation:
        来自Python文档：
            > Naive datetime instances are assumed to represent local time
            > 假设朴素的日期时间实例代表本地时间
        Therefore, calling "since.timestamp()" will get the UTC timestamp, after applying the
        因此，在应用之后，调用“since.timestamp()”将获取 UTC 时间戳
        transformation from local timezone to UTC.
        从本地时区到 UTC 的转换。
        This works for timezones UTC+ since then the result will contain trades from a few hours
        这适用于 UTC+ 时区，因为那时结果将包含几个小时内的交易
        instead of from the last 5 seconds, however fails for UTC- timezones,
        而不是从最后 5 秒开始，但是对于 UTC 时区失败，
        since we're then asking for trades with a "since" argument in the future.
        因为我们要求将来的交易带有“since”参数。

        :param order_id order_id: Order-id as given when creating the order
        中文：:param order_id order_id: 创建订单时给定的订单 ID
        :param pair: Pair the order is for
        中文：:parampair: 配对顺序
        :param since: datetime object of the order creation time. Assumes object is in UTC.
        中文：:paramsince: 订单创建时间的日期时间对象。假设对象采用 UTC。
        """
        if self._config["dry_run"]:
            return []
        if not self.exchange_has("fetchMyTrades"):
            return []
        try:
            # Allow 5s offset to catch slight time offsets (discovered in #1185)
            # 允许 5 秒偏移以捕获轻微的时间偏移（在 #1185 中发现）
            # since needs to be int in milliseconds
            # 因为需要以毫秒为单位的 int
            _params = params if params else {}
            my_trades = self._api.fetch_my_trades(
                pair,
                int((since.replace(tzinfo=UTC).timestamp() - 5) * 1000),
                params=_params,
            )
            matched_trades = [trade for trade in my_trades if trade["order"] == order_id]

            self._log_exchange_response("get_trades_for_order", matched_trades)

            matched_trades = self._trades_contracts_to_amount(matched_trades)

            return matched_trades
        except ccxt.DDoSProtection as e:
            raise DDosProtection(e) from e
        except (ccxt.OperationFailed, ccxt.ExchangeError) as e:
            raise TemporaryError(
                f"Could not get trades due to {e.__class__.__name__}. Message: {e}"
            ) from e
        except ccxt.BaseError as e:
            raise OperationalException(e) from e

    def get_order_id_conditional(self, order: CcxtOrder) -> str:
        """
        Return order id or id_stop (for conditional orders) based on exchange settings
        根据交易所设置返回订单 ID 或 id_stop（对于有条件订单）

        :param order: ccxt order dict
        中文：:param order: ccxt 订单字典
        :return: correct order id
        中文：:return: 正确的订单id
        """
        if self.get_option("stoploss_query_requires_stop_flag") and (
            order["type"] in ("stoploss", "stop")
        ):
            return safe_value_fallback(order, "id_stop", "id")
        return order["id"]

    @retrier
    def get_fee(
        self,
        symbol: str,
        order_type: str = "",
        side: str = "",
        amount: float = 1,
        price: float = 1,
        taker_or_maker: MakerTaker = "maker",
    ) -> float:
        """
        Retrieve fee from exchange
        从交易所检索费用
        :param symbol: Pair
        中文：:param 符号: 对
        :param order_type: Type of order (market, limit, ...)
        中文：:param order_type: 订单类型（市价、限价...）
        :param side: Side of order (buy, sell)
        中文：:param side: 订单方（买入、卖出）
        :param amount: Amount of order
        中文：:param amount: 订单数量
        :param price: Price of order
        中文：:param Price: 订单价格
        :param taker_or_maker: 'maker' or 'taker' (ignored if "type" is provided)
        中文：:param taker_or_maker: 'maker' 或 'taker' （如果提供了“type”，则忽略）
        """
        if order_type and order_type == "market":
            taker_or_maker = "taker"
        try:
            if self._config["dry_run"] and self._config.get("fee", None) is not None:
                return self._config["fee"]
            # validate that markets are loaded before trying to get fee
            # 在尝试收取费用之前验证市场是否已加载
            if self._api.markets is None or len(self._api.markets) == 0:
                self._api.load_markets(params={})

            return self._api.calculate_fee(
                symbol=symbol,
                type=order_type,
                side=side,
                amount=amount,
                price=price,
                takerOrMaker=taker_or_maker,
            )["rate"]
        except ccxt.DDoSProtection as e:
            raise DDosProtection(e) from e
        except (ccxt.OperationFailed, ccxt.ExchangeError) as e:
            raise TemporaryError(
                f"Could not get fee info due to {e.__class__.__name__}. Message: {e}"
            ) from e
        except ccxt.BaseError as e:
            raise OperationalException(e) from e

    @staticmethod
    def order_has_fee(order: CcxtOrder) -> bool:
        """
        Verifies if the passed in order dict has the needed keys to extract fees,
        验证按顺序传递的字典是否具有提取费用所需的密钥，
        and that these keys (currency, cost) are not empty.
        并且这些键（货币、成本）不为空。
        :param order: Order or trade (one trade) dict
        中文：:param order: 订单或交易（一笔交易）字典
        :return: True if the fee substructure contains currency and cost, false otherwise
        中文：:return: 如果费用子结构包含货币和成本则为 true，否则为 false
        """
        if not isinstance(order, dict):
            return False
        return (
            "fee" in order
            and order["fee"] is not None
            and (order["fee"].keys() >= {"currency", "cost"})
            and order["fee"]["currency"] is not None
            and order["fee"]["cost"] is not None
        )

    def calculate_fee_rate(
        self, fee: dict, symbol: str, cost: float, amount: float
    ) -> float | None:
        """
        Calculate fee rate if it's not given by the exchange.
        如果交易所没有给出费率，则计算费率。
        :param fee: ccxt Fee dict - must contain cost / currency / rate
        中文：:param Fee: ccxt Fee dict - 必须包含成本/货币/费率
        :param symbol: Symbol of the order
        中文：:param symbol: 订单的符号
        :param cost: Total cost of the order
        中文：:param cost: 订单总成本
        :param amount: Amount of the order
        中文：:param amount: 订单金额
        """
        if fee.get("rate") is not None:
            return fee.get("rate")
        fee_curr = fee.get("currency")
        if fee_curr is None:
            return None
        fee_cost = float(fee["cost"])

        # Calculate fee based on order details
        # 根据订单详情计算费用
        if fee_curr == self.get_pair_base_currency(symbol):
            # Base currency - divide by amount
            # 基础货币 - 除以金额
            return round(fee_cost / amount, 8)
        elif fee_curr == self.get_pair_quote_currency(symbol):
            # Quote currency - divide by cost
            # 报价货币 - 除以成本
            return round(fee_cost / cost, 8) if cost else None
        else:
            # If Fee currency is a different currency
            # 如果费用货币是不同的货币
            if not cost:
                # If cost is None or 0.0 -> falsy, return None
                # 如果成本为 None 或 0.0 -> false，则返回 None
                return None
            try:
                fee_to_quote_rate = self.get_conversion_rate(
                    fee_curr, self._config["stake_currency"]
                )
                if not fee_to_quote_rate:
                    raise ValueError("Conversion rate not found.")
            except (ValueError, ExchangeError):
                fee_to_quote_rate = self._config["exchange"].get("unknown_fee_rate", None)
                if not fee_to_quote_rate:
                    return None
            return round((fee_cost * fee_to_quote_rate) / cost, 8)

    def extract_cost_curr_rate(
        self, fee: dict[str, Any], symbol: str, cost: float, amount: float
    ) -> tuple[float, str, float | None]:
        """
        Extract tuple of cost, currency, rate.
        提取成本、货币、汇率的元组。
        Requires order_has_fee to run first!
        需要先运行 order_has_fee！
        :param fee: ccxt Fee dict - must contain cost / currency / rate
        中文：:param Fee: ccxt Fee dict - 必须包含成本/货币/费率
        :param symbol: Symbol of the order
        中文：:param symbol: 订单的符号
        :param cost: Total cost of the order
        中文：:param cost: 订单总成本
        :param amount: Amount of the order
        中文：:param amount: 订单金额
        :return: Tuple with cost, currency, rate of the given fee dict
        中文：:return: 包含成本、货币、给定费用字典的费率的元组
        """
        return (
            float(fee["cost"]),
            fee["currency"],
            self.calculate_fee_rate(fee, symbol, cost, amount),
        )

    # Historic data
    # 历史数据

    def get_historic_ohlcv(
        self,
        pair: str,
        timeframe: str,
        since_ms: int,
        candle_type: CandleType,
        is_new_pair: bool = False,
        until_ms: int | None = None,
    ) -> DataFrame:
        """
        Get candle history using asyncio and returns the list of candles.
        使用 asyncio 获取K线历史记录并返回K线列表。
        Handles all async work for this.
        为此处理所有异步工作。
        Async over one pair, assuming we get `self.ohlcv_candle_limit()` candles per call.
        一对异步，假设每次调用我们得到 `self.OHLCV_candle_limit()` K线。
        :param pair: Pair to download
        中文：:parampair: 配对下载
        :param timeframe: Timeframe to get data for
        中文：:param timeframe: 获取数据的时间范围
        :param since_ms: Timestamp in milliseconds to get history from
        中文：:paramsince_ms: 获取历史记录的时间戳（以毫秒为单位）
        :param candle_type: '', mark, index, premiumIndex, or funding_rate
        中文：：参数K线类型：''，标记，指数，溢价指数或资金利率
        :param is_new_pair: used by binance subclass to allow "fast" new pair downloading
        中文：：param is_new_pair：由 binance 子类使用以允许“快速”新对下载
        :param until_ms: Timestamp in milliseconds to get history up to
        中文：:param Until_ms: 获取历史记录的时间戳（以毫秒为单位）
        :return: Dataframe with candle (OHLCV) data
        中文：:return: 带有K线 (OHLCV) 数据的数据框
        """
        with self._loop_lock:
            pair, _, _, data, _ = self.loop.run_until_complete(
                self._async_get_historic_ohlcv(
                    pair=pair,
                    timeframe=timeframe,
                    since_ms=since_ms,
                    until_ms=until_ms,
                    candle_type=candle_type,
                    raise_=True,
                )
            )
        logger.debug(f"Downloaded data for {pair} from ccxt with length {len(data)}.")
        # funding_rates are always complete, so never need to be dropped.
        # funding_rates 始终是完整的，因此永远不需要删除。
        drop_incomplete = (
            self._ohlcv_partial_candle if candle_type != CandleType.FUNDING_RATE else False
        )
        return ohlcv_to_dataframe(
            data, timeframe, pair, fill_missing=False, drop_incomplete=drop_incomplete
        )

    async def _async_get_historic_ohlcv(
        self,
        pair: str,
        timeframe: str,
        since_ms: int,
        candle_type: CandleType,
        raise_: bool = False,
        until_ms: int | None = None,
    ) -> OHLCVResponse:
        """
        Download historic ohlcv
        下载历史 OHLCV
        :param candle_type: Any of the enum CandleType (must match trading mode!)
        中文：:param Candle_type: 任何枚举 CandleType（必须匹配交易模式！）
        """

        one_call = timeframe_to_msecs(timeframe) * self.ohlcv_candle_limit(
            timeframe, candle_type, since_ms
        )
        logger.debug(
            "one_call: %s msecs (%s)",
            one_call,
            dt_humanize_delta(dt_now() - timedelta(milliseconds=one_call)),
        )
        input_coroutines = [
            self._async_get_candle_history(pair, timeframe, candle_type, since)
            for since in range(since_ms, until_ms or dt_ts(), one_call)
        ]

        data: list = []
        # Chunk requests into batches of 100 to avoid overwhelming ccxt Throttling
        # 将请求分成 100 个批次，以避免压倒性的 ccxt 限制
        for input_coro in chunks(input_coroutines, 100):
            results = await asyncio.gather(*input_coro, return_exceptions=True)
            for res in results:
                if isinstance(res, BaseException):
                    logger.warning(f"Async code raised an exception: {repr(res)}")
                    if raise_:
                        raise res
                    continue
                else:
                    # Deconstruct tuple if it's not an exception
                    # 如果不是异常则解构元组
                    p, _, c, new_data, _ = res
                    if p == pair and c == candle_type:
                        data.extend(new_data)
        # Sort data again after extending the result - above calls return in "async order"
        # 扩展结果后再次对数据进行排序 - 上面的调用以“异步顺序”返回
        data = sorted(data, key=lambda x: x[0])
        return (
            pair,
            timeframe,
            candle_type,
            data,
            # funding_rates are always complete, so never need to be dropped.
            # funding_rates 始终是完整的，因此永远不需要删除。
            self._ohlcv_partial_candle if candle_type != CandleType.FUNDING_RATE else False,
        )

    def _try_build_from_websocket(
        self, pair: str, timeframe: str, candle_type: CandleType
    ) -> Coroutine[Any, Any, OHLCVResponse] | None:
        """
        Try to build a coroutine to get data from websocket.
        尝试构建一个协程来从 websocket 获取数据。
        """
        if self._can_use_websocket(self._exchange_ws, pair, timeframe, candle_type):
            candle_ts = dt_ts(timeframe_to_prev_date(timeframe))
            prev_candle_ts = dt_ts(date_minus_candles(timeframe, 1))
            candles = self._exchange_ws.ohlcvs(pair, timeframe)
            half_candle = int(candle_ts - (candle_ts - prev_candle_ts) * 0.5)
            last_refresh_time = int(
                self._exchange_ws.klines_last_refresh.get((pair, timeframe, candle_type), 0)
            )

            if (
                candles
                and (
                    (len(candles) > 1 and candles[-1][0] >= prev_candle_ts)
                    # Edgecase on reconnect, where 1 candle is available but it's the current one
                    # 重新连接时的边缘情况，其中 1 个K线可用，但它是当前的K线
                    or (len(candles) == 1 and candles[-1][0] < candle_ts)
                )
                and last_refresh_time >= half_candle
            ):
                # Usable result, candle contains the previous candle.
                # 可用的结果，K线包含前一个K线。
                # Also, we check if the last refresh time is no more than half the candle ago.
                # 此外，我们还检查上次刷新时间是否不超过烛光的一半。
                logger.debug(f"reuse watch result for {pair}, {timeframe}, {last_refresh_time}")

                return self._exchange_ws.get_ohlcv(pair, timeframe, candle_type, candle_ts)
            logger.info(
                f"Couldn't reuse watch for {pair}, {timeframe}, falling back to REST api. "
                f"{candle_ts < last_refresh_time}, {candle_ts}, {last_refresh_time}, "
                f"{format_ms_time(candle_ts)}, {format_ms_time(last_refresh_time)} "
            )
        return None

    def _can_use_websocket(
        self, exchange_ws: ExchangeWS | None, pair: str, timeframe: str, candle_type: CandleType
    ) -> TypeGuard[ExchangeWS]:
        """
        Check if we can use websocket for this pair.
        检查我们是否可以为此对使用 websocket。
        Acts as typeguard for exchangeWs
        充当交换器的类型保护器
        """
        if exchange_ws and candle_type in (CandleType.SPOT, CandleType.FUTURES):
            return True
        return False

    def _build_coroutine(
        self,
        pair: str,
        timeframe: str,
        candle_type: CandleType,
        since_ms: int | None,
        cache: bool,
    ) -> Coroutine[Any, Any, OHLCVResponse]:
        not_all_data = cache and self.required_candle_call_count > 1
        if cache:
            if self._can_use_websocket(self._exchange_ws, pair, timeframe, candle_type):
                # Subscribe to websocket
                # 订阅网络套接字
                self._exchange_ws.schedule_ohlcv(pair, timeframe, candle_type)

        if cache and (pair, timeframe, candle_type) in self._klines:
            candle_limit = self.ohlcv_candle_limit(timeframe, candle_type)
            min_ts = dt_ts(date_minus_candles(timeframe, candle_limit - 5))

            if ws_resp := self._try_build_from_websocket(pair, timeframe, candle_type):
                # We have a usable websocket response
                # 我们有一个可用的 websocket 响应
                return ws_resp

            # Check if 1 call can get us updated candles without hole in the data.
            # 检查 1 个调用是否可以为我们提供更新的K线图，且数据不会出现漏洞。
            if min_ts < self._pairs_last_refresh_time.get((pair, timeframe, candle_type), 0):
                # Cache can be used - do one-off call.
                # 可以使用缓存 - 进行一次性调用。
                not_all_data = False
            else:
                # Time jump detected, evict cache
                # 检测到时间跳跃，逐出缓存
                logger.info(
                    f"Time jump detected. Evicting cache for {pair}, {timeframe}, {candle_type}"
                )
                del self._klines[(pair, timeframe, candle_type)]

        if not since_ms and (self._ft_has["ohlcv_require_since"] or not_all_data):
            # Multiple calls for one pair - to get more history
            # 一对多次调用 - 获取更多历史记录
            one_call = timeframe_to_msecs(timeframe) * self.ohlcv_candle_limit(
                timeframe, candle_type, since_ms
            )
            move_to = one_call * self.required_candle_call_count
            now = timeframe_to_next_date(timeframe)
            since_ms = dt_ts(now - timedelta(seconds=move_to // 1000))

        if since_ms:
            return self._async_get_historic_ohlcv(
                pair, timeframe, since_ms=since_ms, raise_=True, candle_type=candle_type
            )
        else:
            # One call ... "regular" refresh
            # 一通电话……“定期”刷新
            return self._async_get_candle_history(
                pair, timeframe, since_ms=since_ms, candle_type=candle_type
            )

    def _build_ohlcv_dl_jobs(
        self, pair_list: ListPairsWithTimeframes, since_ms: int | None, cache: bool
    ) -> tuple[list[Coroutine], list[PairWithTimeframe]]:
        """
        Build Coroutines to execute as part of refresh_latest_ohlcv
        构建协程作为refresh_latest_OHLCV的一部分执行
        """
        input_coroutines: list[Coroutine[Any, Any, OHLCVResponse]] = []
        cached_pairs = []
        for pair, timeframe, candle_type in set(pair_list):
            if candle_type == CandleType.FUNDING_RATE and timeframe != (
                ff_tf := self.get_option("funding_fee_timeframe")
            ):
                # TODO: does this message make sense? would docs be better?
                # TODO：这个消息有意义吗？文档会更好吗？
                # if any, this should be cached to avoid log spam!
                # 如果有的话，应该缓存以避免日志垃圾邮件！
                logger.warning(
                    f"Wrong funding rate timeframe {timeframe} for pair {pair}, "
                    f"downloading {ff_tf} instead."
                )
                timeframe = ff_tf
            invalid_timeframe = timeframe not in self.timeframes and candle_type in (
                CandleType.SPOT,
                CandleType.FUTURES,
            )
            if invalid_timeframe:
                logger.warning(
                    f"Cannot download ({pair}, {timeframe}, {candle_type}) combination as this "
                    f"timeframe is not available on {self.name}. Available timeframes are "
                    f"{', '.join(self.timeframes)}."
                )
                continue

            if (
                (pair, timeframe, candle_type) not in self._klines
                or not cache
                or self._now_is_time_to_refresh(pair, timeframe, candle_type)
            ):
                input_coroutines.append(
                    self._build_coroutine(pair, timeframe, candle_type, since_ms, cache)
                )

            else:
                logger.debug(
                    f"Using cached candle (OHLCV) data for {pair}, {timeframe}, {candle_type} ..."
                )
                cached_pairs.append((pair, timeframe, candle_type))

        return input_coroutines, cached_pairs

    def _process_ohlcv_df(
        self,
        pair: str,
        timeframe: str,
        c_type: CandleType,
        ticks: list[list],
        cache: bool,
        drop_incomplete: bool,
    ) -> DataFrame:
        # keeping last candle time as last refreshed time of the pair
        # 将最后一根K线时间保留为该货币对的最后刷新时间
        if ticks and cache:
            idx = -2 if drop_incomplete and len(ticks) > 1 else -1
            self._pairs_last_refresh_time[(pair, timeframe, c_type)] = ticks[idx][0]
        has_cache = cache and (pair, timeframe, c_type) in self._klines
        # in case of existing cache, fill_missing happens after concatenation
        # 如果存在现有缓存，则连接后会发生 fill_missing
        ohlcv_df = ohlcv_to_dataframe(
            ticks,
            timeframe,
            pair=pair,
            fill_missing=not has_cache and c_type != CandleType.FUNDING_RATE,
            drop_incomplete=drop_incomplete,
        )
        # keeping parsed dataframe in cache
        # 将解析后的数据帧保留在缓存中
        if cache:
            if (pair, timeframe, c_type) in self._klines:
                old = self._klines[(pair, timeframe, c_type)]
                # Reassign so we return the updated, combined df
                # 重新分配，以便我们返回更新后的组合 df
                ohlcv_df = clean_ohlcv_dataframe(
                    concat([old, ohlcv_df], axis=0),
                    timeframe,
                    pair,
                    fill_missing=c_type != CandleType.FUNDING_RATE,
                    drop_incomplete=False,
                )
                candle_limit = self.ohlcv_candle_limit(timeframe, self._config["candle_type_def"])
                # Age out old candles
                # 老化旧K线
                ohlcv_df = ohlcv_df.tail(candle_limit + self._startup_candle_count)
                ohlcv_df = ohlcv_df.reset_index(drop=True)
                self._klines[(pair, timeframe, c_type)] = ohlcv_df
            else:
                self._klines[(pair, timeframe, c_type)] = ohlcv_df
        return ohlcv_df

    def refresh_latest_ohlcv(
        self,
        pair_list: ListPairsWithTimeframes,
        *,
        since_ms: int | None = None,
        cache: bool = True,
        drop_incomplete: bool | None = None,
    ) -> dict[PairWithTimeframe, DataFrame]:
        """
        Refresh in-memory OHLCV asynchronously and set `_klines` with the result
        异步刷新内存中的 OHLCV 并使用结果设置 `_klines`
        Loops asynchronously over pair_list and downloads all pairs async (semi-parallel).
        在pair_list上异步循环并异步下载所有对（半并行）。
        Only used in the dataprovider.refresh() method.
        仅在 dataprovider.refresh() 方法中使用。
        :param pair_list: List of 2 element tuples containing pair, interval to refresh
        中文：:parampair_list: 包含pair的2个元素元组列表，刷新间隔
        :param since_ms: time since when to download, in milliseconds
        中文：:paramsince_ms: 从何时开始下载的时间，以毫秒为单位
        :param cache: Assign result to _klines. Useful for one-off downloads like for pairlists
        中文：:param cache: 将结果分配给_klines。对于一次性下载很有用，例如配对列表
        :param drop_incomplete: Control candle dropping.
        中文：:param drop_incomplete: 控制K线掉落。
            Specifying None defaults to _ohlcv_partial_candle
            指定 None 默认为 _OHLCV_partial_candle
        :return: Dict of [{(pair, timeframe): Dataframe}]
        中文：:return: [{(pair, timeframe): Dataframe}] 的字典
        """
        logger.debug("Refreshing candle (OHLCV) data for %d pairs", len(pair_list))

        # Gather coroutines to run
        # 收集要运行的协程
        ohlcv_dl_jobs, cached_pairs = self._build_ohlcv_dl_jobs(pair_list, since_ms, cache)

        results_df = {}
        # Chunk requests into batches of 100 to avoid overwhelming ccxt Throttling
        # 将请求分成 100 个批次，以避免压倒性的 ccxt 限制
        for dl_jobs_batch in chunks(ohlcv_dl_jobs, 100):

            async def gather_coroutines(coro):
                return await asyncio.gather(*coro, return_exceptions=True)

            with self._loop_lock:
                results = self.loop.run_until_complete(gather_coroutines(dl_jobs_batch))

            for res in results:
                if isinstance(res, Exception):
                    logger.warning(f"Async code raised an exception: {repr(res)}")
                    continue
                # Deconstruct tuple (has 5 elements)
                # 解构元组（有 5 个元素）
                pair, timeframe, c_type, ticks, drop_hint = res
                drop_incomplete_ = drop_hint if drop_incomplete is None else drop_incomplete
                ohlcv_df = self._process_ohlcv_df(
                    pair, timeframe, c_type, ticks, cache, drop_incomplete_
                )

                results_df[(pair, timeframe, c_type)] = ohlcv_df

        # Return cached klines
        # 返回缓存的k线
        for pair, timeframe, c_type in cached_pairs:
            results_df[(pair, timeframe, c_type)] = self.klines(
                (pair, timeframe, c_type), copy=False
            )

        return results_df

    def refresh_ohlcv_with_cache(
        self, pairs: list[PairWithTimeframe], since_ms: int
    ) -> dict[PairWithTimeframe, DataFrame]:
        """
        Refresh ohlcv data for all pairs in needed_pairs if necessary.
        如有必要，刷新 Needed_pairs 中所有对的 OHLCV 数据。
        Caches data with expiring per timeframe.
        缓存每个时间范围内过期的数据。
        Should only be used for pairlists which need "on time" expirarion, and no longer cache.
        应该只用于需要“按时”到期的配对列表，并且不再缓存。
        """

        timeframes = {p[1] for p in pairs}
        for timeframe in timeframes:
            if (timeframe, since_ms) not in self._expiring_candle_cache:
                timeframe_in_sec = timeframe_to_seconds(timeframe)
                # Initialise cache
                # 初始化缓存
                self._expiring_candle_cache[(timeframe, since_ms)] = PeriodicCache(
                    ttl=timeframe_in_sec, maxsize=1000
                )

        # Get candles from cache
        # 从缓存中获取K线
        candles = {
            c: self._expiring_candle_cache[(c[1], since_ms)].get(c, None)
            for c in pairs
            if c in self._expiring_candle_cache[(c[1], since_ms)]
        }
        pairs_to_download = [p for p in pairs if p not in candles]
        if pairs_to_download:
            candles = self.refresh_latest_ohlcv(pairs_to_download, since_ms=since_ms, cache=False)
            for c, val in candles.items():
                self._expiring_candle_cache[(c[1], since_ms)][c] = val
        return candles

    def _now_is_time_to_refresh(self, pair: str, timeframe: str, candle_type: CandleType) -> bool:
        # Timeframe in seconds
        # 时间范围（以秒为单位）
        interval_in_sec = timeframe_to_msecs(timeframe)
        plr = self._pairs_last_refresh_time.get((pair, timeframe, candle_type), 0) + interval_in_sec
        # current,active candle open date
        # 当前、活跃K线开盘日期
        now = dt_ts(timeframe_to_prev_date(timeframe))
        return plr < now

    @retrier_async
    async def _async_get_candle_history(
        self,
        pair: str,
        timeframe: str,
        candle_type: CandleType,
        since_ms: int | None = None,
    ) -> OHLCVResponse:
        """
        Asynchronously get candle history data using fetch_ohlcv
        使用 fetch_OHLCV 异步获取K线历史数据
        :param candle_type: '', mark, index, premiumIndex, or funding_rate
        中文：：参数K线类型：''，标记，指数，溢价指数或资金利率
        returns tuple: (pair, timeframe, ohlcv_list)
        返回元组：（对、时间范围、OHLCV_list）
        """
        try:
            # Fetch OHLCV asynchronously
            # 异步获取 OHLCV
            s = "(" + dt_from_ts(since_ms).isoformat() + ") " if since_ms is not None else ""
            logger.debug(
                "Fetching pair %s, %s, interval %s, since %s %s...",
                pair,
                candle_type,
                timeframe,
                since_ms,
                s,
            )
            params = deepcopy(self._ft_has.get("ohlcv_params", {}))
            candle_limit = self.ohlcv_candle_limit(
                timeframe, candle_type=candle_type, since_ms=since_ms
            )

            if candle_type != CandleType.FUNDING_RATE:
                if candle_type and candle_type not in (CandleType.SPOT, CandleType.FUTURES):
                    self.verify_candle_type_support(candle_type)
                    params.update({"price": str(candle_type)})
                data = await self._api_async.fetch_ohlcv(
                    pair, timeframe=timeframe, since=since_ms, limit=candle_limit, params=params
                )
            else:
                # Funding rate
                # 资金费率
                data = await self._fetch_funding_rate_history(
                    pair=pair,
                    timeframe=timeframe,
                    limit=candle_limit,
                    since_ms=since_ms,
                )
            # Some exchanges sort OHLCV in ASC order and others in DESC.
            # 一些交易所按 ASC 顺序对 OHLCV 进行排序，另一些则按 DESC 顺序进行排序。
            # Only sort if necessary to save computing time
            # 仅在必要时排序以节省计算时间
            try:
                if data and data[0][0] > data[-1][0]:
                    data = sorted(data, key=lambda x: x[0])
            except IndexError:
                logger.exception("Error loading %s. Result was %s.", pair, data)
                return pair, timeframe, candle_type, [], self._ohlcv_partial_candle
            logger.debug("Done fetching pair %s, %s interval %s...", pair, candle_type, timeframe)
            return (
                pair,
                timeframe,
                candle_type,
                data,
                # funding_rates are always complete, so never need to be dropped.
                # funding_rates 始终是完整的，因此永远不需要删除。
                self._ohlcv_partial_candle if candle_type != CandleType.FUNDING_RATE else False,
            )

        except ccxt.NotSupported as e:
            raise OperationalException(
                f"Exchange {self._api.name} does not support fetching historical "
                f"candle (OHLCV) data. Message: {e}"
            ) from e
        except ccxt.DDoSProtection as e:
            raise DDosProtection(e) from e
        except (ccxt.OperationFailed, ccxt.ExchangeError) as e:
            raise TemporaryError(
                f"Could not fetch historical candle (OHLCV) data "
                f"for {pair}, {timeframe}, {candle_type} due to {e.__class__.__name__}. "
                f"Message: {e}"
            ) from e
        except ccxt.BaseError as e:
            raise OperationalException(
                f"Could not fetch historical candle (OHLCV) data for "
                f"{pair}, {timeframe}, {candle_type}. Message: {e}"
            ) from e

    async def _fetch_funding_rate_history(
        self,
        pair: str,
        timeframe: str,
        limit: int,
        since_ms: int | None = None,
    ) -> list[list]:
        """
        Fetch funding rate history - used to selectively override this by subclasses.
        获取融资利率历史记录 - 用于通过子类选择性地覆盖此历史记录。
        """
        # Funding rate
        # 资金费率
        data = await self._api_async.fetch_funding_rate_history(pair, since=since_ms, limit=limit)
        # Convert funding rate to candle pattern
        # 将资金费率转换为K线形态
        data = [[x["timestamp"], x["fundingRate"], 0, 0, 0, 0] for x in data]
        return data

    def check_candle_type_support(self, candle_type: CandleType) -> bool:
        """
        Check that the exchange supports the given candle type.
        检查交易所是否支持给定的K线类型。
        :param candle_type: CandleType to verify
        中文：:param Candle_type: 要验证的 CandleType
        :return: True if supported, False otherwise
        中文：:return: 如果支持则为 True，否则为 False
        """
        if candle_type == CandleType.FUNDING_RATE:
            if not self.exchange_has("fetchFundingRateHistory"):
                return False
        elif candle_type not in (CandleType.SPOT, CandleType.FUTURES):
            mapping = {
                CandleType.MARK: "fetchMarkOHLCV",
                CandleType.INDEX: "fetchIndexOHLCV",
                CandleType.PREMIUMINDEX: "fetchPremiumIndexOHLCV",
                CandleType.FUNDING_RATE: "fetchFundingRateHistory",
            }
            _method = mapping.get(candle_type, "fetchOHLCV")
            if not self.exchange_has(_method):
                return False
        return True

    def verify_candle_type_support(self, candle_type: CandleType) -> None:
        """
        Verify that the exchange supports the given candle type.
        验证交易所是否支持给定的K线类型。
        :param candle_type: CandleType to verify
        中文：:param Candle_type: 要验证的 CandleType
        :raises OperationalException: if the candle type is not supported
        中文：：引发OperationalException：如果不支持K线类型
        """
        if not self.check_candle_type_support(candle_type):
            raise OperationalException(
                f"Exchange {self._api.name} does not support fetching {candle_type} candles."
            )

    # fetch Trade data stuff
    # 获取贸易数据

    def needed_candle_for_trades_ms(self, timeframe: str, candle_type: CandleType) -> int:
        candle_limit = self.ohlcv_candle_limit(timeframe, candle_type)
        tf_s = timeframe_to_seconds(timeframe)
        candles_fetched = candle_limit * self.required_candle_call_count

        max_candles = self._config["orderflow"]["max_candles"]

        required_candles = min(max_candles, candles_fetched)
        move_to = (
            tf_s * candle_limit * required_candles
            if required_candles > candle_limit
            else (max_candles + 1) * tf_s
        )

        now = timeframe_to_next_date(timeframe)
        return int((now - timedelta(seconds=move_to)).timestamp() * 1000)

    def _process_trades_df(
        self,
        pair: str,
        timeframe: str,
        c_type: CandleType,
        ticks: list[list],
        cache: bool,
        first_required_candle_date: int,
    ) -> DataFrame:
        # keeping parsed dataframe in cache
        # 将解析后的数据帧保留在缓存中
        trades_df = trades_list_to_df(ticks, True)

        if cache:
            if (pair, timeframe, c_type) in self._trades:
                old = self._trades[(pair, timeframe, c_type)]
                # Reassign so we return the updated, combined df
                # 重新分配，以便我们返回更新后的组合 df
                combined_df = concat([old, trades_df], axis=0)
                logger.debug(f"Clean duplicated ticks from Trades data {pair}")
                trades_df = DataFrame(
                    trades_df_remove_duplicates(combined_df), columns=combined_df.columns
                )
                # Age out old candles
                # 老化旧K线
                trades_df = trades_df[first_required_candle_date < trades_df["timestamp"]]
                trades_df = trades_df.reset_index(drop=True)
            self._trades[(pair, timeframe, c_type)] = trades_df
        return trades_df

    async def _build_trades_dl_jobs(
        self, pairwt: PairWithTimeframe, data_handler, cache: bool
    ) -> tuple[PairWithTimeframe, DataFrame | None]:
        """
        Build coroutines to refresh trades for (they're then called through async.gather)
        构建协程来刷新交易（然后通过 async.gather 调用它们）
        """
        pair, timeframe, candle_type = pairwt
        since_ms = None
        new_ticks: list = []
        all_stored_ticks_df = DataFrame(columns=[*DEFAULT_TRADES_COLUMNS, "date"])
        first_candle_ms = self.needed_candle_for_trades_ms(timeframe, candle_type)
        # refresh, if
        # 刷新，如果
        # a. not in _trades
        # a.不在_trades中
        # b. no cache used
        # b.没有使用缓存
        # c. need new data
        # c.需要新数据
        is_in_cache = (pair, timeframe, candle_type) in self._trades
        if (
            not is_in_cache
            or not cache
            or self._now_is_time_to_refresh_trades(pair, timeframe, candle_type)
        ):
            logger.debug(f"Refreshing TRADES data for {pair}")
            # fetch trades since latest _trades and
            # 获取自最新 _trades 以来的交易以及
            # store together with existing trades
            # 与现有交易一起存储
            try:
                until = None
                from_id = None
                if is_in_cache:
                    from_id = self._trades[(pair, timeframe, candle_type)].iloc[-1]["id"]
                    until = dt_ts()  # now
                    # 现在

                else:
                    until = int(timeframe_to_prev_date(timeframe).timestamp()) * 1000
                    all_stored_ticks_df = data_handler.trades_load(
                        f"{pair}-cached", self.trading_mode
                    )

                    if not all_stored_ticks_df.empty:
                        if (
                            all_stored_ticks_df.iloc[-1]["timestamp"] > first_candle_ms
                            and all_stored_ticks_df.iloc[0]["timestamp"] <= first_candle_ms
                        ):
                            # Use cache and populate further
                            # 使用缓存并进一步填充
                            last_cached_ms = all_stored_ticks_df.iloc[-1]["timestamp"]
                            from_id = all_stored_ticks_df.iloc[-1]["id"]
                            # only use cached if it's closer than first_candle_ms
                            # 仅当比first_candle_ms更接近时才使用缓存
                            since_ms = (
                                last_cached_ms
                                if last_cached_ms > first_candle_ms
                                else first_candle_ms
                            )
                        else:
                            # Skip cache, it's too old
                            # 跳过缓存，它太旧了
                            all_stored_ticks_df = DataFrame(
                                columns=[*DEFAULT_TRADES_COLUMNS, "date"]
                            )

                # from_id overrules with exchange set to id paginate
                # from_id 否决交换设置为 id paginate
                [_, new_ticks] = await self._async_get_trade_history(
                    pair,
                    since=since_ms if since_ms else first_candle_ms,
                    until=until,
                    from_id=from_id,
                )

            except Exception:
                logger.exception(f"Refreshing TRADES data for {pair} failed")
                return pairwt, None

            if new_ticks:
                all_stored_ticks_list = all_stored_ticks_df[DEFAULT_TRADES_COLUMNS].values.tolist()
                all_stored_ticks_list.extend(new_ticks)
                trades_df = self._process_trades_df(
                    pair,
                    timeframe,
                    candle_type,
                    all_stored_ticks_list,
                    cache,
                    first_required_candle_date=first_candle_ms,
                )
                data_handler.trades_store(
                    f"{pair}-cached", trades_df[DEFAULT_TRADES_COLUMNS], self.trading_mode
                )
                return pairwt, trades_df
            else:
                logger.error(f"No new ticks for {pair}")
        return pairwt, None

    def refresh_latest_trades(
        self,
        pair_list: ListPairsWithTimeframes,
        *,
        cache: bool = True,
    ) -> dict[PairWithTimeframe, DataFrame]:
        """
        Refresh in-memory TRADES asynchronously and set `_trades` with the result
        异步刷新内存中的交易并使用结果设置“_trades”
        Loops asynchronously over pair_list and downloads all pairs async (semi-parallel).
        在pair_list上异步循环并异步下载所有对（半并行）。
        Only used in the dataprovider.refresh() method.
        仅在 dataprovider.refresh() 方法中使用。
        :param pair_list: List of 3 element tuples containing (pair, timeframe, candle_type)
        中文：:parampair_list：包含（pair、timeframe、candle_type）的 3 个元素元组的列表
        :param cache: Assign result to _trades. Useful for one-off downloads like for pairlists
        中文：:param cache: 将结果分配给_trades。对于一次性下载很有用，例如配对列表
        :return: Dict of [{(pair, timeframe): Dataframe}]
        中文：:return: [{(pair, timeframe): Dataframe}] 的字典
        """
        from freqtrade.data.history import get_datahandler

        data_handler = get_datahandler(
            self._config["datadir"], data_format=self._config["dataformat_trades"]
        )
        logger.debug("Refreshing TRADES data for %d pairs", len(pair_list))
        results_df = {}
        trades_dl_jobs = []
        for pair_wt in set(pair_list):
            trades_dl_jobs.append(self._build_trades_dl_jobs(pair_wt, data_handler, cache))

        async def gather_coroutines(coro):
            return await asyncio.gather(*coro, return_exceptions=True)

        for dl_job_chunk in chunks(trades_dl_jobs, 100):
            with self._loop_lock:
                results = self.loop.run_until_complete(gather_coroutines(dl_job_chunk))

            for res in results:
                if isinstance(res, Exception):
                    logger.warning(f"Async code raised an exception: {repr(res)}")
                    continue
                pairwt, trades_df = res
                if trades_df is not None:
                    results_df[pairwt] = trades_df

        return results_df

    def _now_is_time_to_refresh_trades(
        self, pair: str, timeframe: str, candle_type: CandleType
    ) -> bool:  # Timeframe in seconds
    # 时间范围（以秒为单位）
        trades = self.trades((pair, timeframe, candle_type), False)
        pair_last_refreshed = int(trades.iloc[-1]["timestamp"])
        full_candle = (
            int(timeframe_to_next_date(timeframe, dt_from_ts(pair_last_refreshed)).timestamp())
            * 1000
        )
        now = dt_ts()
        return full_candle <= now

    # Fetch historic trades
    # 获取历史交易

    @retrier_async
    async def _async_fetch_trades(
        self, pair: str, since: int | None = None, params: dict | None = None
    ) -> tuple[list[list], Any]:
        """
        Asynchronously gets trade history using fetch_trades.
        使用 fetch_trades 异步获取交易历史记录。
        Handles exchange errors, does one call to the exchange.
        处理交换错误，对交换进行一次调用。
        :param pair: Pair to fetch trade data for
        中文：：参数对：配对以获取交易数据
        :param since: Since as integer timestamp in milliseconds
        中文：:paramsince:Since 作为整数时间戳（以毫秒为单位）
        returns: List of dicts containing trades, the next iteration value (new "since" or trade_id)
        返回：包含交易的字典列表，下一次迭代值（新的“since”或trade_id）
        """
        try:
            trades_limit = self._ft_has["trades_limit"]
            # fetch trades asynchronously
            # 异步获取交易
            if params:
                logger.debug("Fetching trades for pair %s, params: %s ", pair, params)
                trades = await self._api_async.fetch_trades(pair, params=params, limit=trades_limit)
            else:
                logger.debug(
                    "Fetching trades for pair %s, since %s %s...",
                    pair,
                    since,
                    "(" + dt_from_ts(since).isoformat() + ") " if since is not None else "",
                )
                trades = await self._api_async.fetch_trades(pair, since=since, limit=trades_limit)
            trades = self._trades_contracts_to_amount(trades)
            pagination_value = self._get_trade_pagination_next_value(trades)
            return trades_dict_to_list(trades), pagination_value
        except ccxt.NotSupported as e:
            raise OperationalException(
                f"Exchange {self._api.name} does not support fetching historical trade data."
                f"Message: {e}"
            ) from e
        except ccxt.DDoSProtection as e:
            raise DDosProtection(e) from e
        except (ccxt.OperationFailed, ccxt.ExchangeError) as e:
            raise TemporaryError(
                f"Could not load trade history due to {e.__class__.__name__}. Message: {e}"
            ) from e
        except ccxt.BaseError as e:
            raise OperationalException(f"Could not fetch trade data. Msg: {e}") from e

    def _valid_trade_pagination_id(self, pair: str, from_id: str) -> bool:
        """
        Verify trade-pagination id is valid.
        验证交易分页 ID 是否有效。
        Workaround for odd Kraken issue where ID is sometimes wrong.
        ID 有时错误的奇怪 Kraken 问题的解决方法。
        """
        return True

    def _get_trade_pagination_next_value(self, trades: list[dict]):
        """
        Extract pagination id for the next "from_id" value
        提取下一个“from_id”值的分页 id
        Applies only to fetch_trade_history by id.
        仅适用于按 id 的 fetch_trade_history。
        """
        if not trades:
            return None
        if self._ft_has["trades_pagination"] == "id":
            return trades[-1].get("id")
        else:
            return trades[-1].get("timestamp")

    async def _async_get_trade_history_id_startup(
        self, pair: str, since: int
    ) -> tuple[list[list], str]:
        """
        override for initial trade_history_id call
        覆盖初始 trade_history_id 调用
        """
        return await self._async_fetch_trades(pair, since=since)

    async def _async_get_trade_history_id(
        self, pair: str, *, until: int, since: int, from_id: str | None = None
    ) -> tuple[str, list[list]]:
        """
        Asynchronously gets trade history using fetch_trades
        使用 fetch_trades 异步获取交易历史记录
        use this when exchange uses id-based iteration (check `self._ft_has["trades_pagination"]`)
        当交换使用基于 id 的迭代时使用此选项（检查 `self._ft_has["trades_pagination"]`）
        :param pair: Pair to fetch trade data for
        中文：：参数对：配对以获取交易数据
        :param since: Since as integer timestamp in milliseconds
        中文：:paramsince:Since 作为整数时间戳（以毫秒为单位）
        :param until: Until as integer timestamp in milliseconds
        中文：:param Until: 直到作为整数时间戳（以毫秒为单位）
        :param from_id: Download data starting with ID (if id is known). Ignores "since" if set.
        中文：:param from_id: 下载以 ID 开头的数据（如果 id 已知）。如果设置则忽略“since”。
        returns tuple: (pair, trades-list)
        返回元组：（对，交易列表）
        """

        trades: list[list] = []
        # DEFAULT_TRADES_COLUMNS: 0 -> timestamp
        # DEFAULT_TRADES_COLUMNS：0 -> 时间戳
        # DEFAULT_TRADES_COLUMNS: 1 -> id
        # DEFAULT_TRADES_COLUMNS：1 -> 标识
        has_overlap = self._ft_has.get("trades_pagination_overlap", True)
        # Skip last trade by default since its the key for the next call
        # 默认跳过最后一笔交易，因为它是下一次调用的关键
        x = slice(None, -1) if has_overlap else slice(None)

        if not from_id or not self._valid_trade_pagination_id(pair, from_id):
            # Fetch first elements using timebased method to get an ID to paginate on
            # 使用基于时间的方法获取第一个元素以获取要分页的 ID
            # Depending on the Exchange, this can introduce a drift at the start of the interval
            # 根据交易所的不同，这可能会在间隔开始时引入漂移
            # of up to an hour.
            # 长达一个小时。
            # e.g. Binance returns the "last 1000" candles within a 1h time interval
            # 例如Binance 返回 1 小时时间间隔内的“最后 1000 个”K线
            # - so we will miss the first trades.
            # - 所以我们会错过第一笔交易。
            t, from_id = await self._async_get_trade_history_id_startup(pair, since=since)
            trades.extend(t[x])
        while True:
            try:
                t, from_id_next = await self._async_fetch_trades(
                    pair, params={self._ft_has["trades_pagination_arg"]: from_id}
                )
                if t:
                    trades.extend(t[x])
                    if from_id == from_id_next or t[-1][0] > until:
                        logger.debug(
                            f"Stopping because from_id did not change. Reached {t[-1][0]} > {until}"
                        )
                        # Reached the end of the defined-download period - add last trade as well.
                        # 已达到定义的下载期结束 - 也添加最后一笔交易。
                        if has_overlap:
                            trades.extend(t[-1:])
                        break

                    from_id = from_id_next
                else:
                    logger.debug("Stopping as no more trades were returned.")
                    break
            except asyncio.CancelledError:
                logger.debug("Async operation Interrupted, breaking trades DL loop.")
                break

        return (pair, trades)

    async def _async_get_trade_history_time(
        self, pair: str, until: int, since: int
    ) -> tuple[str, list[list]]:
        """
        Asynchronously gets trade history using fetch_trades,
        使用 fetch_trades 异步获取交易历史记录，
        when the exchange uses time-based iteration (check `self._ft_has["trades_pagination"]`)
        当交易所使用基于时间的迭代时（检查 `self._ft_has["trades_pagination"]`）
        :param pair: Pair to fetch trade data for
        中文：：参数对：配对以获取交易数据
        :param since: Since as integer timestamp in milliseconds
        中文：:paramsince:Since 作为整数时间戳（以毫秒为单位）
        :param until: Until as integer timestamp in milliseconds
        中文：:param Until: 直到作为整数时间戳（以毫秒为单位）
        returns tuple: (pair, trades-list)
        返回元组：（对，交易列表）
        """

        trades: list[list] = []
        # DEFAULT_TRADES_COLUMNS: 0 -> timestamp
        # DEFAULT_TRADES_COLUMNS：0 -> 时间戳
        # DEFAULT_TRADES_COLUMNS: 1 -> id
        # DEFAULT_TRADES_COLUMNS：1 -> 标识
        while True:
            try:
                t, since_next = await self._async_fetch_trades(pair, since=since)
                if t:
                    # No more trades to download available at the exchange,
                    # 交易所不再提供可供下载的交易，
                    # So we repeatedly get the same trade over and over again.
                    # 所以我们一次又一次地重复进行相同的交易。
                    if since == since_next and len(t) == 1:
                        logger.debug("Stopping because no more trades are available.")
                        break
                    since = since_next
                    trades.extend(t)
                    # Reached the end of the defined-download period
                    # 已达到定义的下载期限结束
                    if until and since_next > until:
                        logger.debug(f"Stopping because until was reached. {since_next} > {until}")
                        break
                else:
                    logger.debug("Stopping as no more trades were returned.")
                    break
            except asyncio.CancelledError:
                logger.debug("Async operation Interrupted, breaking trades DL loop.")
                break

        return (pair, trades)

    async def _async_get_trade_history(
        self,
        pair: str,
        since: int,
        until: int | None = None,
        from_id: str | None = None,
    ) -> tuple[str, list[list]]:
        """
        Async wrapper handling downloading trades using either time or id based methods.
        异步包装器使用基于时间或 ID 的方法处理下载交易。
        """

        logger.debug(
            f"_async_get_trade_history(), pair: {pair}, "
            f"since: {since}, until: {until}, from_id: {from_id}"
        )

        if until is None:
            until = ccxt.Exchange.milliseconds()
            logger.debug(f"Exchange milliseconds: {until}")

        if self._ft_has["trades_pagination"] == "time":
            return await self._async_get_trade_history_time(pair=pair, since=since, until=until)
        elif self._ft_has["trades_pagination"] == "id":
            return await self._async_get_trade_history_id(
                pair=pair, since=since, until=until, from_id=from_id
            )
        else:
            raise OperationalException(
                f"Exchange {self.name} does use neither time, nor id based pagination"
            )

    def get_historic_trades(
        self,
        pair: str,
        since: int,
        until: int | None = None,
        from_id: str | None = None,
    ) -> tuple[str, list]:
        """
        Get trade history data using asyncio.
        使用 asyncio 获取交易历史数据。
        Handles all async work and returns the list of candles.
        处理所有异步工作并返回K线列表。
        Async over one pair, assuming we get `self.ohlcv_candle_limit()` candles per call.
        一对异步，假设每次调用我们得到 `self.OHLCV_candle_limit()` K线。
        :param pair: Pair to download
        中文：:parampair: 配对下载
        :param since: Timestamp in milliseconds to get history from
        中文：:paramsince: 获取历史记录的时间戳（以毫秒为单位）
        :param until: Timestamp in milliseconds. Defaults to current timestamp if not defined.
        中文：:param Until: 时间戳（以毫秒为单位）。如果未定义，则默认为当前时间戳。
        :param from_id: Download data starting with ID (if id is known)
        中文：:param from_id: 下载以 ID 开头的数据（如果 id 已知）
        :returns List of trade data
        中文：:返回交易数据列表
        """
        if not self.exchange_has("fetchTrades"):
            raise OperationalException("This exchange does not support downloading Trades.")

        with self._loop_lock:
            task = asyncio.ensure_future(
                self._async_get_trade_history(pair=pair, since=since, until=until, from_id=from_id)
            )

            for sig in [signal.SIGINT, signal.SIGTERM]:
                try:
                    self.loop.add_signal_handler(sig, task.cancel)
                except (NotImplementedError, RuntimeError):
                    # Not all platforms implement signals (e.g. windows)
                    # 并非所有平台都实现信号（例如 Windows）
                    pass
            return self.loop.run_until_complete(task)

    @retrier
    def _get_funding_fees_from_exchange(self, pair: str, since: datetime | int) -> float:
        """
        Returns the sum of all funding fees that were exchanged for a pair within a timeframe
        返回在一段时间内兑换成货币对的所有资金费用的总和
        Dry-run handling happens as part of _calculate_funding_fees.
        试运行处理作为 _calculate_funding_fees 的一部分进行。
        :param pair: (e.g. ADA/USDT)
        中文：：参数对：（例如 ADA/USDT）
        :param since: The earliest time of consideration for calculating funding fees,
        中文：:paramsince: 计算资金费用的最早考虑时间，
            in unix time or as a datetime
            以 Unix 时间或作为日期时间
        """
        if not self.exchange_has("fetchFundingHistory"):
            raise OperationalException(
                f"fetch_funding_history() is not available using {self.name}"
            )

        if type(since) is datetime:
            since = dt_ts(since)

        try:
            funding_history = self._api.fetch_funding_history(symbol=pair, since=since)
            self._log_exchange_response(
                "funding_history", funding_history, add_info=f"pair: {pair}, since: {since}"
            )
            return sum(fee["amount"] for fee in funding_history)
        except ccxt.DDoSProtection as e:
            raise DDosProtection(e) from e
        except (ccxt.OperationFailed, ccxt.ExchangeError) as e:
            raise TemporaryError(
                f"Could not get funding fees due to {e.__class__.__name__}. Message: {e}"
            ) from e
        except ccxt.BaseError as e:
            raise OperationalException(e) from e

    @retrier
    def get_leverage_tiers(self) -> dict[str, list[dict]]:
        try:
            return self._api.fetch_leverage_tiers()
        except ccxt.DDoSProtection as e:
            raise DDosProtection(e) from e
        except (ccxt.OperationFailed, ccxt.ExchangeError) as e:
            raise TemporaryError(
                f"Could not load leverage tiers due to {e.__class__.__name__}. Message: {e}"
            ) from e
        except ccxt.BaseError as e:
            raise OperationalException(e) from e

    @retrier_async
    async def get_market_leverage_tiers(self, symbol: str) -> tuple[str, list[dict]]:
        """
        Leverage tiers per symbol
        每个交易品种的杠杆等级
        """
        try:
            tier = await self._api_async.fetch_market_leverage_tiers(symbol)
            return symbol, tier
        except ccxt.DDoSProtection as e:
            raise DDosProtection(e) from e
        except (ccxt.OperationFailed, ccxt.ExchangeError) as e:
            raise TemporaryError(
                f"Could not load leverage tiers for {symbol}"
                f" due to {e.__class__.__name__}. Message: {e}"
            ) from e
        except ccxt.BaseError as e:
            raise OperationalException(e) from e

    def load_leverage_tiers(self) -> dict[str, list[dict]]:
        if self.trading_mode == TradingMode.FUTURES:
            if self.exchange_has("fetchLeverageTiers"):
                # Fetch all leverage tiers at once
                # 一次获取所有杠杆级别
                return self.get_leverage_tiers()
            elif self.exchange_has("fetchMarketLeverageTiers"):
                # Must fetch the leverage tiers for each market separately
                # 必须分别获取每个市场的杠杆级别
                # * This is slow(~45s) on Okx, makes ~90 api calls to load all linear swap markets
                # * 这在 Okx 上很慢（约 45 秒），需要约 90 个 api 调用来加载所有线性掉期市场
                markets = self.markets

                symbols = [
                    symbol
                    for symbol, market in markets.items()
                    if (
                        self.market_is_future(market)
                        and market["quote"] == self._config["stake_currency"]
                    )
                ]

                tiers: dict[str, list[dict]] = {}

                tiers_cached = self.load_cached_leverage_tiers(self._config["stake_currency"])
                if tiers_cached:
                    tiers = tiers_cached

                coros = [
                    self.get_market_leverage_tiers(symbol)
                    for symbol in sorted(symbols)
                    if symbol not in tiers
                ]

                # Be verbose here, as this delays startup by ~1 minute.
                # 这里要详细一些，因为这会延迟大约 1 分钟的启动。
                if coros:
                    logger.info(
                        f"Initializing leverage_tiers for {len(symbols)} markets. "
                        "This will take about a minute."
                    )
                else:
                    logger.info("Using cached leverage_tiers.")

                async def gather_results(input_coro):
                    return await asyncio.gather(*input_coro, return_exceptions=True)

                for input_coro in chunks(coros, 100):
                    with self._loop_lock:
                        results = self.loop.run_until_complete(gather_results(input_coro))

                    for res in results:
                        if isinstance(res, Exception):
                            logger.warning(f"Leverage tier exception: {repr(res)}")
                            continue
                        symbol, tier = res
                        tiers[symbol] = tier
                if len(coros) > 0:
                    self.cache_leverage_tiers(tiers, self._config["stake_currency"])
                logger.info(f"Done initializing {len(symbols)} markets.")

                return tiers
        return {}

    def cache_leverage_tiers(self, tiers: dict[str, list[dict]], stake_currency: str) -> None:
        filename = self._config["datadir"] / "futures" / f"leverage_tiers_{stake_currency}.json"
        if not filename.parent.is_dir():
            filename.parent.mkdir(parents=True)
        data = {
            "updated": datetime.now(UTC),
            "data": tiers,
        }
        file_dump_json(filename, data)

    def load_cached_leverage_tiers(
        self, stake_currency: str, cache_time: timedelta | None = None
    ) -> dict[str, list[dict]] | None:
        """
        Load cached leverage tiers from disk
        从磁盘加载缓存的杠杆层
        :param cache_time: The maximum age of the cache before it is considered outdated
        中文：:param cache_time: 缓存被认为过期之前的最大寿命
        """
        if not cache_time:
            # Default to 4 weeks
            # 默认为 4 周
            cache_time = timedelta(weeks=4)
        filename = self._config["datadir"] / "futures" / f"leverage_tiers_{stake_currency}.json"
        if filename.is_file():
            try:
                tiers = file_load_json(filename)
                updated = tiers.get("updated")
                if updated:
                    updated_dt = parser.parse(updated)
                    if updated_dt < datetime.now(UTC) - cache_time:
                        logger.info("Cached leverage tiers are outdated. Will update.")
                        return None
                return tiers.get("data")
            except Exception:
                logger.exception("Error loading cached leverage tiers. Refreshing.")
        return None

    def fill_leverage_tiers(self) -> None:
        """
        Assigns property _leverage_tiers to a dictionary of information about the leverage
        将属性 _leverage_tiers 分配给有关杠杆的信息字典
        allowed on each pair
        每对允许
        """
        leverage_tiers = self.load_leverage_tiers()
        for pair, tiers in leverage_tiers.items():
            pair_tiers = []
            for tier in tiers:
                pair_tiers.append(self.parse_leverage_tier(tier))
            self._leverage_tiers[pair] = pair_tiers

    def parse_leverage_tier(self, tier) -> LeverageTier:
        info = tier.get("info", {})
        return {
            "minNotional": tier["minNotional"],
            "maxNotional": tier["maxNotional"],
            "maintenanceMarginRate": tier["maintenanceMarginRate"],
            "maxLeverage": tier["maxLeverage"],
            "maintAmt": float(info["cum"]) if "cum" in info else None,
        }

    def get_max_leverage(self, pair: str, stake_amount: float | None) -> float:
        """
        Returns the maximum leverage that a pair can be traded at
        返回货币对可交易的最大杠杆
        :param pair: The base/quote currency pair being traded
        中文：:parampair: 交易的基础/报价货币对
        :stake_amount: The total value of the traders margin_mode in quote currency
        中文：:stake_amount: 交易者margin_mode的总价值（以报价货币计）
        """

        if self.trading_mode == TradingMode.SPOT:
            return 1.0

        if self.trading_mode == TradingMode.FUTURES:
            # Checks and edge cases
            # 检查和边缘情况
            if stake_amount is None:
                raise OperationalException(
                    f"{self.name}.get_max_leverage requires argument stake_amount"
                )

            if pair not in self._leverage_tiers:
                # Maybe raise exception because it can't be traded on futures?
                # 也许因为它不能在期货上交易而提出例外？
                return 1.0

            pair_tiers = self._leverage_tiers[pair]

            if stake_amount == 0:
                return pair_tiers[0]["maxLeverage"]  # Max lev for lowest amount
                # 最低金额的最高等级

            # Find the appropriate tier based on stake_amount
            # 根据stake_amount找到合适的层级
            prior_max_lev = None
            for tier in pair_tiers:
                # Adjust notional by leverage to do a proper comparison
                # 通过杠杆调整名义以进行适当的比较
                min_stake = tier["minNotional"] / (prior_max_lev or tier["maxLeverage"])
                max_stake = (
                    tier["maxNotional"] / tier["maxLeverage"]
                    if tier["maxNotional"] is not None
                    else float("inf")
                )
                prior_max_lev = tier["maxLeverage"]
                if min_stake <= stake_amount <= max_stake:
                    return tier["maxLeverage"]
                if stake_amount < min_stake and stake_amount <= max_stake:
                    # TODO: Remove this warning eventually
                    # TODO：最终删除此警告
                    # Code could be simplified by removing the check for min-stake in the above
                    # 可以通过删除上面对最小权益的检查来简化代码
                    # condition, making this branch unnecessary.
                    # 条件，使得这个分支不必要。
                    logger.warning(
                        f"Fallback to next higher leverage tier for {pair}, stake: {stake_amount}, "
                        f"min_stake: {min_stake}."
                    )
                    return tier["maxLeverage"]

            #     else:  # if on the last tier
            # else: # 如果在最后一层
            if stake_amount > max_stake:
                # If stake is > than max tradeable amount
                # 如果股份大于最大可交易金额
                raise InvalidOrderException(f"Stake amount {stake_amount} too high for {pair}")

            raise OperationalException(
                f"Looped through all tiers without finding a max leverage for {pair}. "
                "Should never be reached."
            )

        elif self.trading_mode == TradingMode.MARGIN:  # Search markets.limits for max lev
        # 搜索 market.limits 的最高级别
            market = self.markets[pair]
            if market["limits"]["leverage"]["max"] is not None:
                return market["limits"]["leverage"]["max"]
            else:
                return 1.0  # Default if max leverage cannot be found
                # 如果找不到最大杠杆，则默认
        else:
            return 1.0

    def _get_max_notional_from_tiers(self, pair: str, leverage: float) -> float | None:
        """
        get max_notional from leverage_tiers
        从 lever_tiers 获取 max_notional
        :param pair: The base/quote currency pair being traded
        中文：:parampair: 交易的基础/报价货币对
        :param leverage: The leverage to be used
        中文：:param lever: 要使用的杠杆
        :return: The maximum notional value for the given leverage or None if not found
        中文：:return: 给定杠杆的最大名义价值，如果没有找到则为 None
        """
        if self.trading_mode != TradingMode.FUTURES:
            return None
        if pair not in self._leverage_tiers:
            return None
        pair_tiers = self._leverage_tiers[pair]
        for tier in reversed(pair_tiers):
            if leverage <= tier["maxLeverage"]:
                return tier["maxNotional"]
        return None

    @retrier
    def _set_leverage(
        self,
        leverage: float,
        pair: str | None = None,
        accept_fail: bool = False,
    ):
        """
        Set's the leverage before making a trade, in order to not
        在进行交易之前设置杠杆，以免
        have the same leverage on every trade
        每笔交易都有相同的杠杆
        """
        if self._config["dry_run"] or not self.exchange_has("setLeverage"):
            # Some exchanges only support one margin_mode type
            # 某些交易所仅支持一种 margin_mode 类型
            return
        if self._ft_has.get("floor_leverage", False) is True:
            # Rounding for binance ...
            # 币安四舍五入...
            leverage = floor(leverage)
        try:
            res = self._api.set_leverage(symbol=pair, leverage=leverage)
            self._log_exchange_response("set_leverage", res)
        except ccxt.DDoSProtection as e:
            raise DDosProtection(e) from e
        except (ccxt.BadRequest, ccxt.OperationRejected, ccxt.InsufficientFunds) as e:
            if not accept_fail:
                raise TemporaryError(
                    f"Could not set leverage due to {e.__class__.__name__}. Message: {e}"
                ) from e
        except (ccxt.OperationFailed, ccxt.ExchangeError) as e:
            raise TemporaryError(
                f"Could not set leverage due to {e.__class__.__name__}. Message: {e}"
            ) from e
        except ccxt.BaseError as e:
            raise OperationalException(e) from e

    def get_interest_rate(self) -> float:
        """
        Retrieve interest rate - necessary for Margin trading.
        检索利率 - 保证金交易所必需的。
        Should not call the exchange directly when used from backtesting.
        在回测中使用时不应直接调用交易所。
        """
        return 0.0

    def funding_fee_cutoff(self, open_date: datetime) -> bool:
        """
        Funding fees are only charged at full hours (usually every 4-8h).
        资金费用仅在全天收取（通常每 4-8 小时一次）。
        Therefore a trade opening at 10:00:01 will not be charged a funding fee until the next hour.
        因此，在 10:00:01 开仓的交易将在下一小时之前收取资金费用。
        :param open_date: The open date for a trade
        中文：:param open_date: 交易的开放日期
        :return: True if the date falls on a full hour, False otherwise
        中文：:return: 如果日期是整点，则为 True，否则为 False
        """
        return open_date.minute == 0 and open_date.second == 0

    @retrier
    def set_margin_mode(
        self,
        pair: str,
        margin_mode: MarginMode,
        accept_fail: bool = False,
        params: dict | None = None,
    ):
        """
        Set's the margin mode on the exchange to cross or isolated for a specific pair
        将交易所的保证金模式设置为交叉或隔离特定货币对
        :param pair: base/quote currency pair (e.g. "ADA/USDT")
        中文：：参数对：基础/报价货币对（例如“ADA/USDT”）
        """
        if self._config["dry_run"] or not self.exchange_has("setMarginMode"):
            # Some exchanges only support one margin_mode type
            # 某些交易所仅支持一种 margin_mode 类型
            return

        if params is None:
            params = {}
        try:
            res = self._api.set_margin_mode(margin_mode.value, pair, params)
            self._log_exchange_response("set_margin_mode", res)
        except ccxt.DDoSProtection as e:
            raise DDosProtection(e) from e
        except (ccxt.BadRequest, ccxt.OperationRejected) as e:
            if not accept_fail:
                raise TemporaryError(
                    f"Could not set margin mode due to {e.__class__.__name__}. Message: {e}"
                ) from e
        except (ccxt.OperationFailed, ccxt.ExchangeError) as e:
            raise TemporaryError(
                f"Could not set margin mode due to {e.__class__.__name__}. Message: {e}"
            ) from e
        except ccxt.BaseError as e:
            raise OperationalException(e) from e

    def _fetch_and_calculate_funding_fees(
        self,
        pair: str,
        amount: float,
        is_short: bool,
        open_date: datetime,
        close_date: datetime | None = None,
    ) -> float:
        """
        Fetches and calculates the sum of all funding fees that occurred for a pair
        获取并计算一对发生的所有资金费用的总和
        during a futures trade.
        在期货交易期间。
        Only used during dry-run or if the exchange does not provide a funding_rates endpoint.
        仅在试运行期间或交易所不提供资金费率端点时使用。
        :param pair: The quote/base pair of the trade
        中文：:parampair: 交易的报价/基础对
        :param amount: The quantity of the trade
        中文：:param amount: 交易数量
        :param is_short: trade direction
        中文：:param is_short: 交易方向
        :param open_date: The date and time that the trade started
        中文：:param open_date: 交易开始的日期和时间
        :param close_date: The date and time that the trade ended
        中文：:param close_date: 交易结束的日期和时间
        """

        if self.funding_fee_cutoff(open_date):
            # Shift back to 1h candle to avoid missing funding fees
            # 转回 1 小时K线以避免错过资金费用
            # Only really relevant for trades very close to the full hour
            # 仅与非常接近整小时的交易真正相关
            open_date = timeframe_to_prev_date("1h", open_date)
        timeframe = self._ft_has["mark_ohlcv_timeframe"]
        timeframe_ff = self._ft_has["funding_fee_timeframe"]
        mark_price_type = CandleType.from_string(self._ft_has["mark_ohlcv_price"])

        if not close_date:
            close_date = datetime.now(UTC)
        since_ms = dt_ts(timeframe_to_prev_date(timeframe, open_date))

        mark_comb: PairWithTimeframe = (pair, timeframe, mark_price_type)
        funding_comb: PairWithTimeframe = (pair, timeframe_ff, CandleType.FUNDING_RATE)

        candle_histories = self.refresh_latest_ohlcv(
            [mark_comb, funding_comb],
            since_ms=since_ms,
            cache=False,
            drop_incomplete=False,
        )
        try:
            # we can't assume we always get histories - for example during exchange downtimes
            # 我们不能假设我们总能获得历史记录 - 例如在交易所停机期间
            funding_rates = candle_histories[funding_comb]
            mark_rates = candle_histories[mark_comb]
        except KeyError:
            raise ExchangeError("Could not find funding rates.") from None

        funding_mark_rates = self.combine_funding_and_mark(funding_rates, mark_rates)

        return self.calculate_funding_fees(
            funding_mark_rates,
            amount=amount,
            is_short=is_short,
            open_date=open_date,
            close_date=close_date,
        )

    @staticmethod
    def combine_funding_and_mark(
        funding_rates: DataFrame, mark_rates: DataFrame, futures_funding_rate: int | None = None
    ) -> DataFrame:
        """
        Combine funding-rates and mark-rates dataframes
        结合融资利率和标记利率数据框
        :param funding_rates: Dataframe containing Funding rates (Type FUNDING_RATE)
        中文：：paramfunding_rates：包含资金费率的数据框（类型FUNDING_RATE）
        :param mark_rates: Dataframe containing Mark rates (Type mark_ohlcv_price)
        中文：：param mark_rates：包含标记率的数据帧（类型mark_OHLCV_price）
        :param futures_funding_rate: Fake funding rate to use if funding_rates are not available
        中文：：param futures_funding_rate：如果funding_rates不可用，则使用虚假的资金费率
        """
        relevant_cols = ["date", "open_mark", "open_fund"]
        if futures_funding_rate is None:
            return mark_rates.merge(
                funding_rates, on="date", how="inner", suffixes=["_mark", "_fund"]
            )[relevant_cols]
        else:
            if len(funding_rates) == 0:
                # No funding rate candles - full fillup with fallback variable
                # 无融资利率K线 - 完全填充后备变量
                mark_rates["open_fund"] = futures_funding_rate
                return mark_rates.rename(
                    columns={
                        "open": "open_mark",
                        "close": "close_mark",
                        "high": "high_mark",
                        "low": "low_mark",
                        "volume": "volume_mark",
                    }
                )[relevant_cols]

            else:
                # Fill up missing funding_rate candles with fallback value
                # 用后备值填充缺失的funding_rateK线
                combined = mark_rates.merge(
                    funding_rates, on="date", how="left", suffixes=["_mark", "_fund"]
                )
                # Fill only leading missing funding rates so gaps stay untouched
                # 仅填补主要缺失的融资利率，从而保持缺口不变
                first_valid_idx = combined["open_fund"].first_valid_index()
                if first_valid_idx is None:
                    combined["open_fund"] = futures_funding_rate
                else:
                    is_leading_na = (combined.index <= first_valid_idx) & combined[
                        "open_fund"
                    ].isna()
                    combined.loc[is_leading_na, "open_fund"] = futures_funding_rate
                return combined[relevant_cols].dropna()

    def calculate_funding_fees(
        self,
        df: DataFrame,
        amount: float,
        is_short: bool,
        open_date: datetime,
        close_date: datetime,
        time_in_ratio: float | None = None,
    ) -> float:
        """
        calculates the sum of all funding fees that occurred for a pair during a futures trade
        计算期货交易期间货币对发生的所有资金费用的总和
        :param df: Dataframe containing combined funding and mark rates
        中文：：param df：包含组合资金和标记率的数据帧
                   as `open_fund` and `open_mark`.
                   如“open_fund”和“open_mark”。
        :param amount: The quantity of the trade
        中文：:param amount: 交易数量
        :param is_short: trade direction
        中文：:param is_short: 交易方向
        :param open_date: The date and time that the trade started
        中文：:param open_date: 交易开始的日期和时间
        :param close_date: The date and time that the trade ended
        中文：:param close_date: 交易结束的日期和时间
        :param time_in_ratio: Not used by most exchange classes
        中文：:param time_in_ratio: 大多数交换类不使用
        """
        fees: float = 0

        if not df.empty:
            df1 = df[(df["date"] >= open_date) & (df["date"] <= close_date)]
            fees = sum(df1["open_fund"] * df1["open_mark"] * amount)
        if isnan(fees):
            fees = 0.0
        # Negate fees for longs as funding_fees expects it this way based on live endpoints.
        # 取消多头费用，因为funding_fees根据实时端点期望以这种方式进行。
        return fees if is_short else -fees

    def get_funding_fees(
        self, pair: str, amount: float, is_short: bool, open_date: datetime
    ) -> float:
        """
        Fetch funding fees, either from the exchange (live) or calculates them
        从交易所（实时）获取资金费用或计算它们
        based on funding rate/mark price history
        基于资金费率/标记价格历史
        :param pair: The quote/base pair of the trade
        中文：:parampair: 交易的报价/基础对
        :param is_short: trade direction
        中文：:param is_short: 交易方向
        :param amount: Trade amount
        中文：:param amount: 交易金额
        :param open_date: Open date of the trade
        中文：:param open_date: 交易的开放日期
        :return: funding fee since open_date
        中文：:return: 自 open_date 以来的资金费用
        """
        if self.trading_mode == TradingMode.FUTURES:
            try:
                if self._config["dry_run"]:
                    funding_fees = self._fetch_and_calculate_funding_fees(
                        pair, amount, is_short, open_date
                    )
                else:
                    funding_fees = self._get_funding_fees_from_exchange(pair, open_date)
                return funding_fees
            except ExchangeError:
                logger.warning(f"Could not update funding fees for {pair}.")

        return 0.0

    def get_liquidation_price(
        self,
        pair: str,
        # Dry-run
        # 试运行
        open_rate: float,  # Entry price of position
        # 持仓入场价
        is_short: bool,
        amount: float,  # Absolute value of position size
        # 头寸大小的绝对值
        stake_amount: float,
        leverage: float,
        wallet_balance: float,
        open_trades: list | None = None,
    ) -> float | None:
        """
        Set's the margin mode on the exchange to cross or isolated for a specific pair
        将交易所的保证金模式设置为交叉或隔离特定货币对
        """
        if self.trading_mode == TradingMode.SPOT:
            return None
        elif self.trading_mode != TradingMode.FUTURES:
            raise OperationalException(
                f"{self.name} does not support {self.margin_mode} {self.trading_mode}"
            )

        liquidation_price = None
        if self._config["dry_run"] or not self.exchange_has("fetchPositions"):
            liquidation_price = self.dry_run_liquidation_price(
                pair=pair,
                open_rate=open_rate,
                is_short=is_short,
                amount=amount,
                leverage=leverage,
                stake_amount=stake_amount,
                wallet_balance=wallet_balance,
                open_trades=open_trades or [],
            )
        else:
            positions = self.fetch_positions(pair)
            if len(positions) > 0:
                pos = positions[0]
                liquidation_price = pos["liquidationPrice"]

        if liquidation_price is not None:
            buffer_amount = abs(open_rate - liquidation_price) * self.liquidation_buffer
            liquidation_price_buffer = (
                liquidation_price - buffer_amount if is_short else liquidation_price + buffer_amount
            )
            return max(liquidation_price_buffer, 0.0)
        else:
            return None

    def dry_run_liquidation_price(
        self,
        pair: str,
        open_rate: float,
        is_short: bool,
        amount: float,
        stake_amount: float,
        leverage: float,
        wallet_balance: float,
        open_trades: list,
    ) -> float | None:
        """
        Important: Must be fetching data from cached values as this is used by backtesting!
        重要提示：必须从缓存值中获取数据，因为这是回溯测试使用的！
        PERPETUAL:
        永久：
         gate: https://www.gate.io/help/futures/futures/27724/liquidation-price-bankruptcy-price
         门：https://www.gate.io/help/futures/futures/27724/liquidation-price-bankruptcy-price
         > Liquidation Price = (Entry Price ± Margin / Contract Multiplier / Size) /
         > 强平价格 = (入场价格 ± 保证金 / 合约乘数 / 规模) /
                                [ 1 ± (Maintenance Margin Ratio + Taker Rate)]
                                [ 1 ± (维持保证金率 + Taker 率)]
            Wherein, "+" or "-" depends on whether the contract goes long or short:
            其中，“+”或“-”取决于合约是做多还是做空：
            "-" for long, and "+" for short.
            “-”为长，“+”为短。

         okx: https://www.okx.com/support/hc/en-us/articles/
         okx：https://www.okx.com/support/hc/en-us/articles/
            360053909592-VI-Introduction-to-the-isolated-mode-of-Single-Multi-currency-Portfolio-margin
            360053909592-六-单多币种组合保证金隔离模式介绍

        :param pair: Pair to calculate liquidation price for
        中文：:parampair: 计算强平价格的配对
        :param open_rate: Entry price of position
        中文：:param open_rate: 持仓入场价格
        :param is_short: True if the trade is a short, false otherwise
        中文：:param is_short: 如果交易是空头，则为 true，否则为 false
        :param amount: Absolute value of position size incl. leverage (in base currency)
        中文：:param amount: 头寸大小的绝对值，包括。杠杆（基础货币）
        :param stake_amount: Stake amount - Collateral in settle currency.
        中文：:param vote_amount：质押金额 - 以结算货币表示的抵押品。
        :param leverage: Leverage used for this position.
        中文：:param lever: 该仓位使用的杠杆。
        :param wallet_balance: Amount of margin_mode in the wallet being used to trade
        中文：:param wallet_balance: 用于交易的钱包中的 margin_mode 金额
            Cross-Margin Mode: crossWalletBalance
            全仓模式：crossWalletBalance
            Isolated-Margin Mode: isolatedWalletBalance
            逐仓模式：isolatedWalletBalance
        :param open_trades: List of other open trades in the same wallet
        中文：:param open_trades: 同一钱包中其他未平仓交易列表
        """

        market = self.markets[pair]
        # default to some default fee if not available from exchange
        # 如果交易所无法提供，则默认收取一些默认费用
        taker_fee_rate = market["taker"] or self._api.describe().get("fees", {}).get(
            "trading", {}
        ).get("taker", 0.001)
        mm_ratio, _ = self.get_maintenance_ratio_and_amt(pair, stake_amount)

        if self.trading_mode == TradingMode.FUTURES and self.margin_mode == MarginMode.ISOLATED:
            if market["inverse"]:
                raise OperationalException("Freqtrade does not yet support inverse contracts")

            value = wallet_balance / amount

            mm_ratio_taker = mm_ratio + taker_fee_rate
            if is_short:
                return (open_rate + value) / (1 + mm_ratio_taker)
            else:
                return (open_rate - value) / (1 - mm_ratio_taker)
        else:
            raise OperationalException(
                "Freqtrade only supports isolated futures for leverage trading"
            )

    def get_maintenance_ratio_and_amt(
        self,
        pair: str,
        notional_value: float,
    ) -> tuple[float, float | None]:
        """
        Important: Must be fetching data from cached values as this is used by backtesting!
        重要提示：必须从缓存值中获取数据，因为这是回溯测试使用的！
        :param pair: Market symbol
        中文：：参数对：市场符号
        :param notional_value: The total trade amount in quote currency
        中文：:param notional_value: 以报价货币计的总交易金额
        :return: (maintenance margin ratio, maintenance amount)
        中文：:return:(维持保证金比例、维持金额)
        """

        if (
            self._config.get("runmode") in OPTIMIZE_MODES
            or self.exchange_has("fetchLeverageTiers")
            or self.exchange_has("fetchMarketLeverageTiers")
        ):
            if pair not in self._leverage_tiers:
                raise InvalidOrderException(
                    f"Maintenance margin rate for {pair} is unavailable for {self.name}"
                )

            pair_tiers = self._leverage_tiers[pair]

            for tier in reversed(pair_tiers):
                if notional_value >= tier["minNotional"]:
                    return (tier["maintenanceMarginRate"], tier["maintAmt"])

            raise ExchangeError("nominal value can not be lower than 0")
            # The lowest notional_floor for any pair in fetch_leverage_tiers is always 0 because it
            # fetch_leverage_tiers 中任何对的最低 notional_floor 始终为 0，因为它
            # describes the min amt for a tier, and the lowest tier will always go down to 0
            # 描述一个层的最小 amt，最低层将始终下降到 0
        else:
            raise ExchangeError(f"Cannot get maintenance ratio using {self.name}")

    def check_delisting_time(self, pair: str) -> datetime | None:
        """
        Check if the pair gonna be delisted.
        检查这对是否会被除名。
        This function should be overridden by the exchange class if the exchange
        如果交换器是交换器，则该函数应该被交换器类覆盖
        provides such information.
        提供此类信息。
        By default, it returns None.
        默认情况下，它返回 None。
        :param pair: Market symbol
        中文：：参数对：市场符号
        :return: Datetime if the pair gonna be delisted, None otherwise
        中文：:return: 如果该对将被除名，则为日期时间，否则为 None
        """
        return None
