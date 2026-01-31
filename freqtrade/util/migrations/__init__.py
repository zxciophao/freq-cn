from freqtrade.exchange import Exchange
from freqtrade.util.migrations.funding_rate_mig import migrate_funding_fee_timeframe


def migrate_data(config, exchange: Exchange | None = None) -> None:
    """
    Migrate persisted data from old formats to new formats
    中文：将持久数据从旧格式迁移到新格式
    """

    migrate_funding_fee_timeframe(config, exchange)


def migrate_live_content(config, exchange: Exchange | None = None) -> None:
    """
    Migrate database content from old formats to new formats
    中文：将数据库内容从旧格式迁移到新格式
    Used for dry/live mode.
    中文：用于干/活模式。
    """
    # Currently not used
    # 目前未使用
    pass
