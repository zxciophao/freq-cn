(function () {
  "use strict";

  if (window.__FREQUI_ZH__) return;
  window.__FREQUI_ZH__ = true;

  var TRANSLATIONS = {
    "freqtrade ui": "Freqtrade 界面",
    "trade": "交易",
    "trades": "交易",
    "Trades": "交易",
    "dashboard": "仪表盘",
    "Dashboard": "仪表盘",
    "chart": "图表",
    "logs": "日志",
    "settings": "设置",
    "frequi settings": "FreqUI 设置",
    "ui settings": "UI 设置",
    "ui version": "UI 版本",
    "reset layout": "重置布局",
    "show open trades in header": "在页眉显示持仓交易",
    "show only open trades": "仅显示持仓交易",
    "utc timezone": "UTC 时区",
    "multi pane": "多面板",
    "multi pair": "多交易对",
    "filter": "筛选",
    "login": "登录",
    "logout": "退出登录",
    "username": "用户名",
    "password": "密码",
    "remember me": "记住我",
    "metric": "指标",
    "value": "数值",
    "roi closed trades": "已平仓 ROI",
    "roi all trades": "全部交易 ROI",
    "total trade count": "交易总数",
    "bot started": "机器人启动",
    "first trade opened": "首笔交易开启",
    "latest trade opened": "最新交易开启",
    "win / loss": "胜/负",
    "winrate": "胜率",
    "expectancy (ratio)": "期望值（比率）",
    "avg. duration": "平均持仓时长",
    "best performing": "最佳表现",
    "trading volume": "交易量",
    "max drawdown": "最大回撤",
    "current drawdown": "当前回撤",
    "open trades": "持仓交易",
    "open trades ": "持仓交易",
    "open rate": "开仓价格",
    "current rate": "当前价格",
    "close rate": "平仓价",
    "current profit %": "当前利润%",
    "stake amount": "投入金额",
    "total stake": "总投入",
    "open date": "开仓时间",
    "currently no open trades.": "当前没有持仓交易。",
    "show chart areas": "显示图表区域",
    "heikin ashi": "平均K线",
    "use heikin ashi candles": "使用平均K线",
    "default": "默认",
    "entry": "入场",
    "exit": "出场",
    "trades": "交易",
    "dry-run": "模拟运行",
    "dry run": "模拟运行",
    "currently running": "当前运行中",
    "currently running,": "当前运行中，",
    "candles": "蜡烛图",
    "volume": "成交量",
    "loading...": "加载中...",
    "not loaded yet.": "尚未加载。",
    "no data available": "暂无可用数据",
    "failed to load data": "加载数据失败",
    "unknown": "未知",
    "spinning": "加载中",
    "online": "在线",
    "pair": "交易对",
    "amount": "数量",
    "amount in": "金额(以...)",
    "id": "ID",
    "balance": "余额",
    "Balance": "余额",
    "Bot Name": "机器人名称",
    "bot balance": "机器人余额",
    "account balance": "账户余额",
    "showing bot balance": "显示机器人余额",
    "showing account balance": "显示账户余额",
    "show all balances": "显示全部余额",
    "hide small balances": "隐藏小额余额",
    "currency": "币种",
    "available": "可用",
    "total": "合计",
    "price": "价格",
    "close profit": "平仓利润",
    "closed profit": "已实现利润",
    "open profit": "持仓利润",
    "total profit": "总利润",
    "realized profit": "已实现利润",
    "current profit": "当前利润",
    "profit %": "利润%",
    "profit factor": "利润因子",
    "avg profit": "平均利润",
    "avg profit %": "平均利润%",
    "win rate": "胜率",
    "trade history": "交易历史",
    "trade detail": "交易详情",
    "general": "概览",
    "trade id": "交易ID",
    "entry tag": "入场标签",
    "details": "详情",
    "min/max rate": "最低/最高价",
    "open-fees": "开仓手续费",
    "fees close": "平仓手续费",
    "initial stoploss": "初始止损",
    "current stoploss dist": "当前止损距离",
    "stoploss last updated": "止损最近更新",
    "futures": "合约",
    "margin": "保证金",
    "direction": "方向",
    "funding fees": "资金费用",
    "interest rate": "利率",
    "liquidation price": "强平价",
    "orders": "订单",
    "filled": "已成交",
    "remaining": "剩余",
    "trade log": "交易日志",
    "trades log": "交易日志",
    "timeframe:": "周期：",
    "timeframe": "周期",
    "timerange:": "时间范围：",
    "start": "启动",
    "stop": "停止",
    "pause": "暂停",
    "resume": "继续",
    "reload": "重新加载",
    "refresh": "刷新",
    "reset": "重置",
    "Reset": "重置",
    "cancel": "取消",
    "confirm": "确认",
    "save": "保存",
    "delete": "删除",
    "apply": "应用",
    "advanced options": "高级选项",
    "advanced options (erase data, download trades, and custom exchange settings) will only be applied when this section is expanded.": "高级选项（清除数据、下载成交记录、自定义交易所设置）仅在展开此区域时生效。",
    "backtesting": "回测",
    "backtesting settings": "回测设置",
    "backtesting metrics": "回测指标",
    "download data": "下载数据",
    "downloading data": "正在下载数据",
    "select pairs": "选择交易对",
    "pairs from template": "模板交易对",
    "use pairs from pairlist config": "使用交易对列表配置",
    "add all pairs from pairlist config - requires the pairlist config to have ran first.": "从交易对列表配置添加全部交易对 - 需要先运行交易对列表配置。",
    "select timeframes": "选择周期",
    "time selection": "时间选择",
    "use custom timerange": "使用自定义时间范围",
    "days to download:": "下载天数：",
    "days to download": "下载天数",
    "erase existing data": "清除已有数据",
    "download trades instead of ohlcv data": "下载成交记录而非 OHLCV 数据",
    "select candle types": "选择K线类型",
    "when no candle-type is selected, freqtrade will download the necessary candle types for regular operation automatically.": "未选择K线类型时，Freqtrade 将自动下载正常运行所需的K线类型。",
    "custom exchange": "自定义交易所",
    "start download": "开始下载",
    "all usdt pairs": "全部 USDT 交易对",
    "all usdt futures pairs": "全部 USDT 合约交易对",
    "spot": "现货",
    "futures": "合约",
    "funding rate": "资金费率",
    "mark": "标记",
    "index": "指数",
    "premium index": "溢价指数",
    "pairlist": "交易对列表",
    "Pairlist": "交易对列表",
    "pairlist config": "交易对列表配置",
    "first entry in the pairlist must be a generating pairlist, like staticpairlist or volumepairlist.": "交易对列表首项必须是生成型列表，例如 StaticPairList 或 VolumePairList。",
    "whitelist": "白名单",
    "blacklist": "黑名单",
    "config": "配置",
    "results": "结果",
    "copy": "复制",
    "evaluate": "评估",
    "add": "添加",
    "bot name": "机器人名称",
    "show this bot in dashboard": "在仪表盘显示此机器人",
    "toggle all bots": "切换所有机器人",
    "available bots": "可用机器人",
    "No bot selected": "未选择机器人",
    "add new bot": "添加新机器人",
    "login info expired!": "登录信息已过期！",
    "freqtrade bot login": "Freqtrade 机器人登录",
    "welcome to the freqtrade ui": "欢迎使用 Freqtrade 界面",
    "this page allows you to control your trading bot.": "此页面允许你控制你的交易机器人。",
    "if you need any help, please refer to the": "如需帮助，请参阅",
    "freqtrade documentation": "Freqtrade 文档",
    "have fun -": "祝你使用愉快 -",
    "wishes you the freqtrade team": "Freqtrade 团队敬上",
    "saving dashboard": "正在保存仪表盘",
    "(dry)": "（模拟）",
    "(live)": "（实盘）",
    "(mixed dry and live)": "（混合模拟与实盘）",
    "show chart areas": "显示图表区域",
    "use live data": "使用实时数据",
    "current exchange:": "当前交易所：",
    "chart settings": "图表设置",
    "chart scale side": "图表刻度位置",
    "left": "左侧",
    "right": "右侧",
    "only request necessary columns": "仅请求必要列",
    "default number of candles for each pair": "每个交易对默认K线数量",
    "default number of candles for each pair in the chart view.": "图表视图中每个交易对默认K线数量。",
    "candle color preference": "K线颜色偏好",
    "notification settings": "通知设置",
    "entry/exit notifications": "入场/出场通知",
    "no trades to show...": "没有可显示的交易...",
    "no trades to show.": "没有可显示的交易。",
    "no closed trades so far.": "暂无已平仓交易。",
    "no open trades.": "暂无持仓交易。",
    "open trades ": "持仓交易",
    "open trades": "持仓交易",
    "closed trades": "已平仓交易",
    "profit over time": "利润趋势",
    "bot comparison": "机器人对比",
    "profit distribution": "利润分布",
    "trades log": "交易日志",
    "copied!": "已复制！",
    "copy from:": "复制自：",
    "save configuration": "保存配置",
    "evaluate pairlist": "评估交易对列表",
    "plot configurator": "图表配置",
    "this is taking longer than expected ... hold on ...": "加载时间较长... 请稍候...",
    "404 - page not found.": "404 - 页面未找到。",
    "the page you are looking for doesn't exist or was moved.": "你访问的页面不存在或已被移动。",
    "back to home": "返回首页",
    "* Custom entry tag [optional]": "* 自定义条目标签[可选]",
    "*OrderType": "*订单类型",
    "0 bars - 0%": "0 条 - 0%",
    "404 Error.": "404 错误。",
    "Abort": "中止",
    "Abs $": "绝对值 $",
    "Actions": "操作",
    "Add indicator to plot": "添加指标到图表",
    "Add new value": "添加新值",
    "Add Pair to Blacklist": "将交易对加入黑名单",
    "Ahhhhhhhh! The page you are looking for does not exist.": "啊啊啊啊！您正在寻找的页面不存在。",
    "All": "全部",
    "All Trades": "全部交易",
    "Analyze result": "分析结果",
    "API Url": "API 地址",
    "Apply template": "应用模板",
    "Area chart - Fill to (leave empty for line chart)": "面积图 - 填充到（留空则为折线图）",
    "Assumes freqAI configuration is setup in the configuration, and the strategy is a freqAI strategy. Will fail if that's not the case.": "假设配置中设置了freqAI配置，策略为freqAI策略。如果不是这样的话就会失败。",
    "Auto Refresh": "自动刷新",
    "Auto Refresh all bots now": "立即刷新所有机器人",
    "Available results:": "可用结果：",
    "Backtest": "回测",
    "Backtest Time": "回测时间",
    "Backtesting parameters": "回测参数",
    "Backtesting summary": "回测总结",
    "Blacklist - Select (followed by a click on '-') to remove pairs": "黑名单 - 选择（然后单击“-”）以删除交易对",
    "Bot": "机器人",
    "Cache Backtest results:": "缓存回测结果：",
    "Cagr": "复合年化收益率",
    "Calmar": "卡玛比率",
    "Cancel open orders": "取消未成交订单",
    "Click to select all bots": "点击选择所有机器人",
    "Click to select all dry run bots": "点击选择所有模拟机器人",
    "Click to select all live bots": "点击选择所有实盘机器人",
    "Close Actions menu": "关闭操作菜单",
    "Close date": "平仓日期",
    "Close Reason": "平仓原因",
    "Closed trades for all selected bots. Click on a trade to go to the trade page for that trade/bot.": "所选机器人全部已平仓交易。点击交易可进入对应交易/机器人页面。",
    "Color": "颜色",
    "Compare results": "对比结果",
    "Confirm dialog deactivated, Forced exits will be executed immediately. Be careful.": "确认对话框已停用，将立即执行强制退出。当心。",
    "Confirm Dialog deactivated.": "确认对话框已停用。",
    "Consider adding CSS \"box-sizing: border-box\" to this resizable element": "考虑将 CSS“box-sizing: border-box”添加到此可调整大小的元素中",
    "Count": "数量",
    "Cumulative Profit": "累计利润",
    "Daily profit": "每日利润",
    "Data View": "数据视图",
    "Date": "日期",
    "Day": "天",
    "Days": "天",
    "Decide if open trades should be visualized": "决定是否应可视化未平仓交易",
    "Default number of candles to display (defaults to 250)": "默认显示的K线数量（默认 250）",
    "Delete bot": "删除机器人",
    "Delete Lock": "删除锁",
    "Delete result": "删除结果",
    "Delete this Result from UI.": "从界面删除此结果。",
    "Delete this Result.": "删除此结果。",
    "Delete this value.": "删除该值。",
    "Delete trade": "删除交易",
    "Detail timeframe, to simulate intra-candle results. Not setting this will not use this functionality.": "细分周期，用于模拟单根K线内部结果。不设置则不会使用此功能。",
    "Detail Timeframe:": "细分周期：",
    "Don't show open trades in header": "不要在标题中显示未平仓交易",
    "Drawer": "抽屉",
    "Draws": "抽奖",
    "Edit bot": "编辑机器人",
    "Enable FreqAI:": "启用FreqAI：",
    "Enable Protections:": "启用保护：",
    "End Date": "结束日期",
    "Enter Position": "入场",
    "Enter tag": "输入标签",
    "Entries": "参赛作品",
    "Error": "错误",
    "Exit Position": "出场",
    "Exit Reason": "退出原因",
    "Exit trade": "退出交易",
    "Exits": "退出",
    "Expectancy": "期望值",
    "Filename": "文件名",
    "Filter results": "过滤结果",
    "Force enter - Immediately enter a trade at an optional price. Exits are then handled according to strategy rules.": "强制进入 - 立即以可选价格进入交易。然后根据策略规则处理退出。",
    "Force exit all": "强制全部出场",
    "Force exiting a trade": "正在强制出场",
    "Forceexit": "强制出场",
    "ForceExit all": "强制全部出场",
    "Forceexit limit": "强制出场（限价）",
    "Forceexit market": "强制出场（市价）",
    "Forceexit partial": "部分强制出场",
    "formatting": "格式化",
    "FreqAI identifier:": "FreqAI 标识符：",
    "FreqAI Model:": "FreqAI 型号：",
    "Freqtrade CORS documentation": "Freqtrade CORS 文档",
    "Freqtrade logo": "Freqtrade 徽标",
    "Home Logo": "主页徽标",
    "Freqtrade will continue to handle open trades, but will not enter new trades or increase position sizes.": "Freqtrade 仍会处理持仓，但不会新开仓或加仓。",
    "Freqtrader": "Freqtrader",
    "Futures/Margin": "期货/保证金",
    "Graph will always show the latest values for the selected strategy.": "图表将始终显示所选策略的最新值。",
    "Green Down/Red Up": "绿跌/红涨",
    "Green Up/Red Down": "绿涨/红跌",
    "History": "历史",
    "Increase position": "增加仓位",
    "Indicators in this plot": "此图中的指标",
    "Leverage to apply [optional]": "应用杠杆［可选］",
    "Limit": "限价",
    "Load backtest result": "加载回测结果",
    "Load configuration from text box below": "从下面的文本框中加载配置",
    "Load Historic results from disk. You can click on multiple results to load all of them into freqUI.": "从磁盘加载历史结果。您可以单击多个结果将它们全部加载到 freqUI 中。",
    "Load indicator config from template": "从模板加载指标配置",
    "Load Results": "加载结果",
    "Load this Result.": "加载此结果。",
    "loading": "加载中",
    "Lock dynamic Layout": "锁定动态布局",
    "Login again": "重新登录",
    "Login info expired, please login again.": "登录已过期，请重新登录。",
    "Login to your bot": "登录你的机器人",
    "Logout confirmation": "确认退出登录",
    "Long": "多头",
    "Losing Trades": "亏损交易",
    "Losses": "损失",
    "Market": "市价",
    "Market change %": "市场变化%",
    "Max open trades:": "最大持仓数：",
    "Metrics": "指标",
    "Mix Tag": "混合标签",
    "Modify result notes.": "修改结果注释。",
    "Months": "月",
    "Network Error": "网络错误",
    "notes": "备注",
    "Ok": "确定",
    "Open trades of all selected bots. Click on a trade to go to the trade page for that trade/bot.": "所选机器人全部持仓。点击交易可进入对应交易/机器人页面。",
    "Order direction (Long or Short)": "订单方向（多头或空头）",
    "Pair Locks": "交易对锁定",
    "Pair Navigation": "交易对导航",
    "Pairs combined": "配对组合",
    "Pause (StopBuy) - Freqtrade will continue to handle open trades, but will not enter new trades or increase position sizes.": "暂停（StopBuy）- Freqtrade 仍会处理持仓，但不会新开仓或加仓。",
    "Pause - Stop Entering": "暂停 - 停止开仓",
    "Performance": "绩效",
    "Periodic breakdown": "周期拆分",
    "Plot config name": "图表配置名称",
    "Price [optional]": "价格［可选］",
    "Profit": "利润",
    "Profit%": "利润%",
    "Profits for": "利润为",
    "Re-map indicators": "重新映射指标",
    "Really forceexit ALL trades?": "真的强制退出所有交易吗？",
    "Reason": "原因",
    "Rel %": "相对 %",
    "Reload Config - reloads configuration including strategy, resetting all settings changed on the fly.": "重新加载配置（含策略），会重置运行中修改的设置。",
    "Reload configuration (including strategy)?": "重新加载配置（含策略）？",
    "Reload Logs": "重新加载日志",
    "Remove indicator to plot": "从图表移除指标",
    "Reset Backtest": "重置回测",
    "Reset dynamic layouts to how they were.": "重置动态布局为之前状态。",
    "Reset to last saved configuration": "恢复到上次保存的配置",
    "Restore": "恢复",
    "Results Mixed Tag": "结果混合标签",
    "Results per Enter tag": "按入场标签结果",
    "Results per Exit reason": "按出场原因结果",
    "Results per pair": "按交易对结果",
    "ripple": "波纹",
    "Run backtest": "运行回测",
    "Save as Image": "保存为图片",
    "Scatter symbol size": "散点符号大小",
    "Scroll to bottom": "滚动到底部",
    "Select indicator to add": "选择要添加的指标",
    "Select pairs to delete pairs from your blacklist.": "选择对以从黑名单中删除对。",
    "Select Template": "选择模板",
    "Select timezone (UTC is recommended as exchanges usually work in UTC)": "选择时区（建议 UTC，因为交易所通常使用 UTC）",
    "Select which metrics should be shown on a per pair / tag basis.": "选择每个交易对/标签要显示的指标。",
    "Setting": "环境",
    "Sharpe": "夏普比率",
    "Short": "空头",
    "Should the scale be displayed on the right or left?": "刻度应该显示在右侧还是左侧？",
    "Show configuration for easy transfer to a strategy": "显示配置，便于迁移到策略",
    "Show in title": "显示在标题中",
    "Show pill in icon": "在图标上显示提示标记",
    "Shown metrics:": "显示的指标：",
    "Single trades": "单笔交易",
    "Sort by:": "排序方式：",
    "Sortino": "索提诺比率",
    "Stake amount:": "投入金额：",
    "Stake currency:": "计价币种：",
    "standalone": "独立的",
    "Start backtest": "开始回测",
    "Start Date": "开始日期",
    "Start Trading": "开始交易",
    "Starting capital:": "起始资金：",
    "Stop Backtest": "停止回测",
    "Stop Bot": "停止机器人",
    "Stop the bot loop from running?": "确定停止机器人循环？",
    "Stop Trading - Also stops handling open trades.": "停止交易 - 同时停止处理持仓。",
    "Stoploss": "止损",
    "Strategy": "策略",
    "Strategy settings": "策略设置",
    "Strategy2": "策略2",
    "Submit": "提交",
    "Supported": "支持",
    "Target Plot": "目标图表",
    "the main page": "主页",
    "There are no listeners set for this action": "没有为此操作设置侦听器",
    "Time Breakdown": "时间拆分",
    "Toggle Night Mode": "切换夜间模式",
    "Tot Profit %": "总利润 %",
    "Total stake amount": "总投入金额",
    "Trade Navigation": "交易导航",
    "Trades durations": "交易持续时间",
    "Type": "类型",
    "Unlimited stake": "无限股份",
    "Unsupported": "不支持",
    "Until": "直到",
    "Use config default": "使用配置默认值",
    "Use live data from the exchange. Only use if you don't have data downloaded locally.": "使用交易所实时数据。仅在本地没有下载数据时使用。",
    "Use strategy default": "使用策略默认值",
    "Use Template": "使用模板",
    "Use template": "使用模板",
    "Visualize result": "可视化结果",
    "Visualize summary": "可视化摘要",
    "W/L": "胜/负",
    "Weekday": "工作日",
    "Weeks": "周数",
    "Whitelist Methods": "白名单方法",
    "Winning Trades": "获胜交易",
    "Wins": "胜利",
    "Years": "年",
    "bins": "分箱数",
    "coumulative profit": "累计利润",
    "median": "中位数",
    "profit": "利润",
    "trade count": "交易笔数",
    "Trade log": "交易日志",
  };

  var PATTERNS = [
    { re: /^running freqtrade\s+(.+)$/i, rep: "正在运行 Freqtrade $1" },
    { re: /^increasing position for\s+(.+)$/i, rep: "增加仓位：$1" },
    { re: /^actions for\s+(.+)$/i, rep: "$1 的操作" },
    { re: /^open since:\s*(.+)$/i, rep: "开仓至今：$1" },
    { re: /^running with\s+(.+)\s+on\s+(.+)\s+in\s+(.+)\s+markets,\s+with strategy\s+(.+)$/i, rep: function (m, stake, exchange, market, strategy) {
      var marketLower = (market || "").toLowerCase();
      var marketZh = marketLower === "spot" ? "\u73b0\u8d27" : marketLower === "futures" ? "\u5408\u7ea6" : market;
      return "\u8fd0\u884c\u53c2\u6570\uff1a" + stake + "\uff0c\u4ea4\u6613\u6240 " + exchange + "\uff08" + marketZh + "\u5e02\u573a\uff09\uff0c\u7b56\u7565 " + strategy;
    } },
    { re: /^stoploss on exchange is disabled\.?$/i, rep: "\u4ea4\u6613\u6240\u6b62\u635f\u5df2\u7981\u7528" },
    { re: /^stoploss on exchange is enabled\.?$/i, rep: "\u4ea4\u6613\u6240\u6b62\u635f\u5df2\u542f\u7528" },
    { re: /^avg profit\s+(.+)\s+in\s+(\d+)\s+trades,\s+with an average duration of\s+([0-9:]+)(?:\.\s*best pair:\s*(.+))?$/i, rep: function (m, profit, trades, duration, bestPair) {
      var base = "\u5e73\u5747\u5229\u6da6 " + profit + "\uff0c" + trades + " \u7b14\u4ea4\u6613\uff0c\u5e73\u5747\u6301\u4ed3 " + duration;
      if (bestPair) base += "\u3002\u6700\u4f73\u4ea4\u6613\u5bf9\uff1a" + bestPair;
      return base;
    } },
    { re: /^long entries:\s*(\d+)/i, rep: "多头入场：$1" },
    { re: /^long exit:\s*(\d+)/i, rep: "多头出场：$1" },
    { re: /^short entries:\s*(\d+)/i, rep: "空头入场：$1" },
    { re: /^short exits:\s*(\d+)/i, rep: "空头出场：$1" },
    { re: /^backtest-result for\s+(.+)$/i, rep: "回测结果：$1" },
    { re: /^-?\s*profit:\s*(.+)$/i, rep: "利润：$1" },
    { re: /^profit:\s*(.+)$/i, rep: "利润：$1" },
    { re: /^ui version:\s*(.+)$/i, rep: "UI 版本：$1" },
    { re: /^bot start date:\s*(.+)$/i, rep: "机器人启动时间：$1" },
    { re: /^running with\s*(.+)$/i, rep: "运行参数：$1" },
    { re: /^trades, with an average duration of\s*(.+)$/i, rep: "交易，平均持仓时间为 $1" },
    { re: /^trading volume:\s*(.+)$/i, rep: "交易量：$1" },
    { re: /^stoploss on exchange is\s*(.+)$/i, rep: "交易所止损为 $1" },
    { re: /^refreshing ohlcv for pair:\s*(.+)$/i, rep: "正在刷新交易对的 OHLCV：$1" },
    { re: /^deleting pairs:\s*(.+)$/i, rep: "正在删除交易对：$1" },
    { re: /^force entry:\s*(.+)$/i, rep: "强制入场：$1" },
    { re: /^profits for\s*(.+)$/i, rep: "利润：$1" },
    { re: /^markets, with strategy\s*(.+)$/i, rep: "个市场，策略为 $1" },
    { re: /^current exchange:\s*(.+)$/i, rep: "当前交易所：$1" },
    { re: /^stake currency:\s*(.+)$/i, rep: "计价币种：$1" },
    { re: /^increase over initial capital of\s+(.+)$/i, rep: "相比初始资金增长 $1" },
    { re: /^first entry in the pairlist must be\s+(.+)$/i, rep: "交易对列表首项必须为 $1" }
  ];

  var TIME_UNITS = {
    "second": "秒",
    "minute": "分钟",
    "hour": "小时",
    "day": "天",
    "week": "周",
    "month": "个月",
    "year": "年"
  };

  var RELATIVE_PATTERNS = [
    { re: /^about\s+(\d+)\s+(second|minute|hour|day|week|month|year)s?$/i, fn: function (m, n, u) { return "约 " + n + " " + TIME_UNITS[u.toLowerCase()]; } },
    { re: /^almost\s+(\d+)\s+years?$/i, fn: function (m, n) { return "将近 " + n + " 年"; } },
    { re: /^over\s+(\d+)\s+years?$/i, fn: function (m, n) { return "超过 " + n + " 年"; } },
    { re: /^less than\s+(\d+)\s+minutes?$/i, fn: function (m, n) { return "少于 " + n + " 分钟"; } },
    { re: /^less than\s+(\d+)\s+seconds?$/i, fn: function (m, n) { return "少于 " + n + " 秒"; } },
    { re: /^less than a minute$/i, fn: function () { return "不到 1 分钟"; } },
    { re: /^less than a second$/i, fn: function () { return "不到 1 秒"; } },
    { re: /^half a minute$/i, fn: function () { return "半分钟"; } },
    { re: /^(\d+)\s+(second|minute|hour|day|week|month|year)s?\s+ago$/i, fn: function (m, n, u) { return n + " " + TIME_UNITS[u.toLowerCase()] + "前"; } },
    { re: /^(\d+)\s+(second|minute|hour|day|week|month|year)s?$/i, fn: function (m, n, u) { return n + " " + TIME_UNITS[u.toLowerCase()]; } }
  ];

  var DIRECT_TIME_TRANSLATIONS = {
    "timerange:": "时间范围：",
    "start date": "开始日期",
    "end date": "结束日期",
    "time picker": "时间选择器",
    "open time picker": "打开时间选择器",
    "close time picker": "关闭时间选择器",
    "open months overlay": "打开月份选择",
    "open years overlay": "打开年份选择",
    "next month": "下个月",
    "previous month": "上个月",
    "next year": "下一年",
    "previous year": "上一年",
    "toggle overlay": "切换面板",
    "clear value": "清除",
    "calendar icon": "日历图标",
    "today at": "今天",
    "tomorrow at": "明天",
    "yesterday at": "昨天",
    "in the morning": "上午",
    "in the afternoon": "下午",
    "in the evening": "晚上",
    "at night": "夜间",
    "anno domini": "公元",
    "before christ": "公元前"
  };

  function normalize(text) {
    return text.replace(/\s+/g, " ").trim();
  }

  function shouldTranslate(text) {
    if (!text) return false;
    if (/[\u4e00-\u9fff]/.test(text)) return false;
    if (!/[A-Za-z]/.test(text)) return false;
    if (/https?:\/\//i.test(text)) return false;
    if (/\b[A-Z]{2,5}\/[A-Z]{2,5}\b/.test(text)) return false;
    return true;
  }

  function translateCore(core) {
    var direct = TRANSLATIONS[core];
    if (direct) return direct;
    var lower = core.toLowerCase();
    if (lower !== core && TRANSLATIONS[lower]) return TRANSLATIONS[lower];
    if (DIRECT_TIME_TRANSLATIONS[lower]) return DIRECT_TIME_TRANSLATIONS[lower];

    for (var i = 0; i < PATTERNS.length; i++) {
      var p = PATTERNS[i];
      if (p.re.test(core)) {
        return core.replace(p.re, p.rep);
      }
    }

    for (var j = 0; j < RELATIVE_PATTERNS.length; j++) {
      var rp = RELATIVE_PATTERNS[j];
      var m = core.match(rp.re);
      if (m) return rp.fn.apply(null, m);
    }

    return core;
  }

  function translateText(text) {
    if (!shouldTranslate(text)) return text;
    var leading = text.match(/^\s*/)[0];
    var trailing = text.match(/\s*$/)[0];
    var core = text.trim();
    if (!core) return text;

    var normalized = normalize(core);
    var translated = translateCore(normalized);
    if (translated === normalized) {
      translated = translateCore(core);
    }
    if (translated === core || translated === normalized) {
      return text;
    }
    return leading + translated + trailing;
  }

  function translateTextNode(node) {
    var updated = translateText(node.nodeValue);
    if (updated !== node.nodeValue) node.nodeValue = updated;
  }

  function translateAttributes(el) {
    if (!el || el.nodeType !== 1) return;
    var attrList = ["title", "aria-label", "placeholder", "alt", "data-p-tooltip", "data-tooltip"];
    for (var i = 0; i < attrList.length; i++) {
      var attr = attrList[i];
      if (el.hasAttribute(attr)) {
        var val = el.getAttribute(attr);
        var translated = translateText(val);
        if (translated !== val) el.setAttribute(attr, translated);
      }
    }
    if (el.tagName === "INPUT") {
      var type = (el.getAttribute("type") || "").toLowerCase();
      if (type === "button" || type === "submit" || type === "reset") {
        var v = el.value;
        var t = translateText(v);
        if (t !== v) el.value = t;
      }
    }
  }

  function translateTree(root) {
    if (!root) return;
    if (root.nodeType === 3) {
      translateTextNode(root);
      return;
    }
    if (root.nodeType !== 1) return;
    var skipTags = { SCRIPT: true, STYLE: true, NOSCRIPT: true, CODE: true, PRE: true };
    if (skipTags[root.tagName]) return;
    translateAttributes(root);

    var walker = document.createTreeWalker(root, NodeFilter.SHOW_TEXT, null);
    var node;
    while ((node = walker.nextNode())) {
      translateTextNode(node);
    }
  }

  function init() {
    document.documentElement.lang = "zh-CN";
    translateTree(document.body);
    setTimeout(function () { translateTree(document.body); }, 500);
    setTimeout(function () { translateTree(document.body); }, 1500);

    var observer = new MutationObserver(function (mutations) {
      for (var i = 0; i < mutations.length; i++) {
        var m = mutations[i];
        if (m.type === "childList") {
          for (var j = 0; j < m.addedNodes.length; j++) {
            translateTree(m.addedNodes[j]);
          }
        } else if (m.type === "characterData") {
          translateTextNode(m.target);
        } else if (m.type === "attributes") {
          translateAttributes(m.target);
        }
      }
    });

    observer.observe(document.body, {
      subtree: true,
      childList: true,
      characterData: true,
      attributes: true,
      attributeFilter: ["title", "aria-label", "placeholder", "alt", "data-p-tooltip", "data-tooltip", "value"]
    });
  }

  if (document.readyState === "loading") {
    document.addEventListener("DOMContentLoaded", init);
  } else {
    init();
  }
})();
