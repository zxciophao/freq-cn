from freqtrade.constants import Config


def get_dry_run_wallet(config: Config) -> int | float:
    """
    Return dry-run wallet balance in stake currency from configuration.
    中文：从配置中返回以权益货币表示的试运行钱包余额。
    This setup also supports dictionary mode for dry-run-wallet.
    中文：此设置还支持 dry-run-wallet 的字典模式。
    """
    if isinstance(_start_cap := config["dry_run_wallet"], float | int):
        return _start_cap
    else:
        return _start_cap.get(config["stake_currency"], 0.0)
