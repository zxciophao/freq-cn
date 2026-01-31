class FreqtradeException(Exception):
    """
    Freqtrade base exception. Handled at the outermost level.
    中文：Freqtrade 基础异常。在最外层处理。
    All other exception types are subclasses of this exception type.
    中文：所有其他异常类型都是该异常类型的子类。
    """


class OperationalException(FreqtradeException):
    """
    Requires manual intervention and will stop the bot.
    中文：需要手动干预并将停止机器人。
    Most of the time, this is caused by an invalid Configuration.
    中文：大多数时候，这是由无效的配置引起的。
    """


class ConfigurationError(OperationalException):
    """
    Configuration error. Usually caused by invalid configuration.
    中文：配置错误。通常是由无效配置引起的。
    """


class DependencyException(FreqtradeException):
    """
    Indicates that an assumed dependency is not met.
    中文：表示不满足假定的依赖关系。
    This could happen when there is currently not enough money on the account.
    中文：当帐户中当前没有足够的资金时，可能会发生这种情况。
    """


class PricingError(DependencyException):
    """
    Subclass of DependencyException.
    中文：DependencyException 的子类。
    Indicates that the price could not be determined.
    中文：表示无法确定价格。
    Implicitly a buy / sell operation.
    中文：隐式的买入/卖出操作。
    """


class ExchangeError(DependencyException):
    """
    Error raised out of the exchange.
    中文：交易所引发的错误。
    Has multiple Errors to determine the appropriate error.
    中文：有多个错误来确定适当的错误。
    """


class InvalidOrderException(ExchangeError):
    """
    This is returned when the order is not valid. Example:
    中文：当订单无效时返回此信息。例子：
    If stoploss on exchange order is hit, then trying to cancel the order
    中文：如果达到兑换订单的止损，则尝试取消订单
    should return this exception.
    中文：应该返回这个异常。
    """


class RetryableOrderError(InvalidOrderException):
    """
    This is returned when the order is not found.
    中文：当未找到订单时返回此信息。
    This Error will be repeated with increasing backoff (in line with DDosError).
    中文：随着退避时间的增加，此错误将重复出现（与 DDosError 一致）。
    """


class InsufficientFundsError(InvalidOrderException):
    """
    This error is used when there are not enough funds available on the exchange
    中文：当交易所没有足够的可用资金时会出现此错误
    to create an order.
    中文：创建订单。
    """


class TemporaryError(ExchangeError):
    """
    Temporary network or exchange related error.
    中文：与网络或交换相关的临时错误。
    This could happen when an exchange is congested, unavailable, or the user
    中文：当交换拥挤、不可用或用户无法访问时，可能会发生这种情况
    has networking problems. Usually resolves itself after a time.
    中文：有网络问题。通常在一段时间后会自行解决。
    """


class DDosProtection(TemporaryError):
    """
    Temporary error caused by DDOS protection.
    中文：DDOS防护造成的临时错误。
    Bot will wait for a second and then retry.
    中文：机器人将等待一秒钟，然后重试。
    """


class StrategyError(FreqtradeException):
    """
    Errors with custom user-code detected.
    中文：检测到自定义用户代码错误。
    Usually caused by errors in the strategy.
    中文：通常是由于策略错误造成的。
    """
