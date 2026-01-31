"""
Various tool function for Freqtrade and scripts
中文：Freqtrade 和脚本的各种工具功能
"""

import gzip
import logging
from collections.abc import Iterator, Mapping
from io import StringIO
from pathlib import Path
from typing import Any, TextIO
from urllib.parse import urlparse

import pandas as pd
import rapidjson

from freqtrade.enums import SignalTagType, SignalType


logger = logging.getLogger(__name__)


def dump_json_to_file(file_obj: TextIO, data: Any) -> None:
    """
    Dump JSON data into a file object
    中文：将 JSON 数据转储到文件对象中
    :param file_obj: File object to write to
    中文：file_obj：要写入的文件对象
    :param data: JSON Data to save
    中文：data：要保存的 JSON 数据
    """
    rapidjson.dump(data, file_obj, default=str, number_mode=rapidjson.NM_NATIVE)


def file_dump_json(filename: Path, data: Any, is_zip: bool = False, log: bool = True) -> None:
    """
    Dump JSON data into a file
    中文：将 JSON 数据转储到文件中
    :param filename: file to create
    中文：filename：要创建的文件
    :param is_zip: if file should be zip
    中文：is_zip：如果文件应该是 zip
    :param data: JSON Data to save
    中文：data：要保存的 JSON 数据
    :return:
    """

    if is_zip:
        if filename.suffix != ".gz":
            filename = filename.with_suffix(".gz")
        if log:
            logger.info(f'dumping json to "{filename}"')

        with gzip.open(filename, "wt", encoding="utf-8") as fpz:
            dump_json_to_file(fpz, data)
    else:
        if log:
            logger.info(f'dumping json to "{filename}"')
        with filename.open("w") as fp:
            dump_json_to_file(fp, data)

    logger.debug(f'done writing json to "{filename}"')


def json_load(datafile: TextIO) -> Any:
    """
    load data with rapidjson
    中文：使用rapidjson加载数据
    Use this to have a consistent experience,
    中文：用它来获得一致的体验，
    set number_mode to "NM_NATIVE" for greatest speed
    中文：将 number_mode 设置为“NM_NATIVE”以获得最大速度
    """
    return rapidjson.load(datafile, number_mode=rapidjson.NM_NATIVE)


def file_load_json(file: Path):
    if file.suffix != ".gz":
        gzipfile = file.with_suffix(file.suffix + ".gz")
    else:
        gzipfile = file
    # Try gzip file first, otherwise regular json file.
    # 首先尝试 gzip 文件，否则使用常规 json 文件。
    if gzipfile.is_file():
        logger.debug(f"Loading historical data from file {gzipfile}")
        with gzip.open(gzipfile, "rt", encoding="utf-8") as datafile:
            pairdata = json_load(datafile)
    elif file.is_file():
        logger.debug(f"Loading historical data from file {file}")
        with file.open() as datafile:
            pairdata = json_load(datafile)
    else:
        return None
    return pairdata


def is_file_in_dir(file: Path, directory: Path) -> bool:
    """
    Helper function to check if file is in directory.
    中文：检查文件是否在目录中的帮助函数。
    """
    return file.is_file() and file.parent.samefile(directory)


def pair_to_filename(pair: str) -> str:
    for ch in ["/", " ", ".", "@", "$", "+", ":"]:
        pair = pair.replace(ch, "_")
    return pair


def deep_merge_dicts(source, destination, allow_null_overrides: bool = True):
    """
    Values from Source override destination, destination is returned (and modified!!)
    中文：来自源的值覆盖目标，返回目标（并修改！！）
    Sample:
    中文：样本：
    >>> a = { 'first' : { 'rows' : { 'pass' : 'dog', 'number' : '1' } } }
    中文：>>> a = { '第一个' : { '行' : { '通过' : '狗', '数字' : '1' } } }
    >>> b = { 'first' : { 'rows' : { 'fail' : 'cat', 'number' : '5' } } }
    中文：>>> b = { '第一个' : { '行' : { '失败' : '猫', '数字' : '5' } } }
    >>> merge(b, a) == { 'first' : { 'rows' : { 'pass' : 'dog', 'fail' : 'cat', 'number' : '5' } } }
    中文：>>> merge(b, a) == { '第一个' : { '行' : { '通过' : '狗', '失败' : '猫', '数字' : '5' } } }
    True
    中文：真的
    """
    for key, value in source.items():
        if isinstance(value, dict):
            # get node or create one
            # 获取节点或创建一个
            node = destination.setdefault(key, {})
            deep_merge_dicts(value, node, allow_null_overrides)
        elif value is not None or allow_null_overrides:
            destination[key] = value

    return destination


def round_dict(d, n):
    """
    Rounds float values in the dict to n digits after the decimal point.
    中文：将字典中的浮点值四舍五入到小数点后 n 位。
    """
    return {k: (round(v, n) if isinstance(v, float) else v) for k, v in d.items()}


DictMap = dict[str, Any] | Mapping[str, Any]


def safe_value_fallback(obj: DictMap, key1: str, key2: str | None = None, default_value=None):
    """
    Search a value in obj, return this if it's not None.
    中文：在 obj 中搜索一个值，如果不是 None 则返回该值。
    Then search key2 in obj - return that if it's not none - then use default_value.
    中文：然后在 obj 中搜索 key2 - 如果不是 None 则返回 - 然后使用 default_value。
    Else falls back to None.
    中文：否则返回 None。
    """
    if key1 in obj and obj[key1] is not None:
        return obj[key1]
    else:
        if key2 and key2 in obj and obj[key2] is not None:
            return obj[key2]
    return default_value


def safe_value_fallback2(dict1: DictMap, dict2: DictMap, key1: str, key2: str, default_value=None):
    """
    Search a value in dict1, return this if it's not None.
    中文：在 dict1 中搜索一个值，如果不是 None 则返回该值。
    Fall back to dict2 - return key2 from dict2 if it's not None.
    中文：回退到 dict2 - 如果 key2 不是 None，则从 dict2 返回 key2。
    Else falls back to None.
    中文：否则返回 None。

    """
    if key1 in dict1 and dict1[key1] is not None:
        return dict1[key1]
    else:
        if key2 in dict2 and dict2[key2] is not None:
            return dict2[key2]
    return default_value


def plural(num: float, singular: str, plural: str | None = None) -> str:
    return singular if (num == 1 or num == -1) else plural or singular + "s"


def chunks(lst: list[Any], n: int) -> Iterator[list[Any]]:
    """
    Split lst into chunks of the size n.
    中文：将 lst 分割成大小为 n 的块。
    :param lst: list to split into chunks
    中文：lst：列表分成块
    :param n: number of max elements per chunk
    中文：n：每个块的最大元素数
    :return: None
    中文：返回：没有任何
    """
    for chunk in range(0, len(lst), n):
        yield (lst[chunk : chunk + n])


def parse_db_uri_for_logging(uri: str):
    """
    Helper method to parse the DB URI and return the same DB URI with the password censored
    中文：用于解析 DB URI 并返回相同的 DB URI 和密码审查的辅助方法
    if it contains it. Otherwise, return the DB URI unchanged
    中文：如果它包含它。否则，返回数据库 URI 不变
    :param uri: DB URI to parse for logging
    中文：uri：用于解析日志记录的数据库 URI
    """
    parsed_db_uri = urlparse(uri)
    if not parsed_db_uri.netloc:  # No need for censoring as no password was provided
    # 由于未提供密码，因此无需审查
        return uri
    pwd = parsed_db_uri.netloc.split(":")[1].split("@")[0]
    return parsed_db_uri.geturl().replace(f":{pwd}@", ":*****@")


def dataframe_to_json(dataframe: pd.DataFrame) -> str:
    """
    Serialize a DataFrame for transmission over the wire using JSON
    中文：使用 JSON 序列化 DataFrame 以通过线路传输
    :param dataframe: A pandas DataFrame
    中文：dataframe：熊猫数据框
    :returns: A JSON string of the pandas DataFrame
    中文：返回：s：pandas DataFrame 的 JSON 字符串
    """
    return dataframe.to_json(orient="split")


def json_to_dataframe(data: str) -> pd.DataFrame:
    """
    Deserialize JSON into a DataFrame
    中文：将 JSON 反序列化为 DataFrame
    :param data: A JSON string
    中文：data：JSON 字符串
    :returns: A pandas DataFrame from the JSON string
    中文：返回：s：来自 JSON 字符串的 pandas DataFrame
    """
    dataframe = pd.read_json(StringIO(data), orient="split")
    if "date" in dataframe.columns:
        dataframe["date"] = pd.to_datetime(dataframe["date"], unit="ms", utc=True)

    return dataframe


def remove_entry_exit_signals(dataframe: pd.DataFrame):
    """
    Remove Entry and Exit signals from a DataFrame
    中文：从 DataFrame 中删除进入和退出信号

    :param dataframe: The DataFrame to remove signals from
    中文：dataframe：要从中删除信号的 DataFrame
    """
    dataframe[SignalType.ENTER_LONG.value] = 0
    dataframe[SignalType.EXIT_LONG.value] = 0
    dataframe[SignalType.ENTER_SHORT.value] = 0
    dataframe[SignalType.EXIT_SHORT.value] = 0
    dataframe[SignalTagType.ENTER_TAG.value] = None
    dataframe[SignalTagType.EXIT_TAG.value] = None

    return dataframe


def append_candles_to_dataframe(left: pd.DataFrame, right: pd.DataFrame) -> pd.DataFrame:
    """
    Append the `right` dataframe to the `left` dataframe
    中文：将“右”数据框附加到“左”数据框

    :param left: The full dataframe you want appended to
    中文：left：您想要附加到的完整数据框
    :param right: The new dataframe containing the data you want appended
    中文：right：包含要附加的数据的新数据框
    :returns: The dataframe with the right data in it
    中文：返回：s：其中包含正确数据的数据框
    """
    if left.iloc[-1]["date"] != right.iloc[-1]["date"]:
        left = pd.concat([left, right])

    # Only keep the last 1500 candles in memory
    # 只保留最后 1500 根蜡烛
    left = left[-1500:] if len(left) > 1500 else left
    left.reset_index(drop=True, inplace=True)

    return left
