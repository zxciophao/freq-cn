from pycoingecko import CoinGeckoAPI


class FtCoinGeckoApi(CoinGeckoAPI):
    """
    Simple wrapper around pycoingecko's api to support Demo API keys.
    中文：pycoingecko 的 api 的简单包装，以支持演示 API 密钥。
    """

    def __init__(self, api_key: str = "", *, is_demo=True, retries=5):
        if api_key and is_demo:
            super().__init__(retries=retries, demo_api_key=api_key)
        else:
            super().__init__(api_key=api_key, retries=retries)
