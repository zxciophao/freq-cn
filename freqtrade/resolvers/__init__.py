# flake8: noqa: F401
# 薄片8：I：F401
# isort: off
# 类别：关闭
from freqtrade.resolvers.iresolver import IResolver
from freqtrade.resolvers.exchange_resolver import ExchangeResolver

# isort: on
# 类别： 开
# Don't import HyperoptResolver to avoid loading the whole Optimize tree
# 不要导入 HyperoptResolver 以避免加载整个 Optimize 树
# from freqtrade.resolvers.hyperopt_resolver import HyperOptResolver
# 从 freqtrade.resolvers.hyperopt_resolver 导入 HyperOptResolver
from freqtrade.resolvers.pairlist_resolver import PairListResolver
from freqtrade.resolvers.protection_resolver import ProtectionResolver
from freqtrade.resolvers.strategy_resolver import StrategyResolver
