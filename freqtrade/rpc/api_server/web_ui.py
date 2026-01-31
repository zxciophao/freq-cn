import os
from pathlib import Path

from fastapi import APIRouter
from fastapi.exceptions import HTTPException
from starlette.responses import FileResponse, HTMLResponse


router_ui = APIRouter()
_overlay_marker = "window.__FREQUI_ZH__"


def _get_overlay_file() -> Path:
    """获取汉化文件路径，优先查找 api_server 目录"""
    from freqtrade.configuration import Configuration
    
    # 1. 优先使用环境变量
    env_overlay = os.getenv('FREQTRADE_WEB_UI_OVERLAY')
    if env_overlay:
        return Path(env_overlay)
    
    # 2. 其次使用配置文件
    try:
        config = Configuration.from_files([])
        if config.get('api_server', {}).get('web_ui_overlay'):
            return Path(config['api_server']['web_ui_overlay'])
    except Exception:
        pass
    
    # 3. 优先查找当前目录下的 zh_overlay.js（api_server 目录）
    api_server_dir = Path(__file__).parent
    api_server_overlay = api_server_dir / "zh_overlay.js"
    if api_server_overlay.is_file():
        return api_server_overlay
    
    # 4. 查找 user_data/zh_overlay.js
    user_data_dir = Path.cwd() / "user_data"
    if user_data_dir.exists():
        user_data_overlay = user_data_dir / "zh_overlay.js"
        if user_data_overlay.is_file():
            return user_data_overlay
    
    # 5. 最后使用默认路径（不推荐）
    return Path(__file__).parent / "ui/zh_overlay.js"


_overlay_file = _get_overlay_file()


def _inject_overlay(html: str) -> str:
    if _overlay_marker in html or not _overlay_file.is_file():
        return html
    overlay = _overlay_file.read_text(encoding="utf-8", errors="ignore")
    script = f"\n<script>\n{overlay}\n</script>\n"
    if "</body>" in html:
        return html.replace("</body>", script + "</body>")
    return html + script


@router_ui.get("/favicon.ico", include_in_schema=False)
async def favicon():
    return FileResponse(str(Path(__file__).parent / "ui/favicon.ico"))


@router_ui.get("/fallback_file.html", include_in_schema=False)
async def fallback():
    return FileResponse(str(Path(__file__).parent / "ui/fallback_file.html"))


@router_ui.get("/ui_version", include_in_schema=False)
async def ui_version():
    from freqtrade.commands.deploy_ui import read_ui_version

    uibase = Path(__file__).parent / "ui/installed/"
    version = read_ui_version(uibase)

    return {
        "version": version if version else "not_installed",
    }


@router_ui.get("/{rest_of_path:path}", include_in_schema=False)
async def index_html(rest_of_path: str):
    """
    Emulate path fallback to index.html.
    """
    if rest_of_path.startswith("api") or rest_of_path.startswith("."):
        raise HTTPException(status_code=404, detail="Not Found")
    uibase = Path(__file__).parent / "ui/installed/"
    filename = uibase / rest_of_path
    # It's security relevant to check "relative_to".
    # Without this, Directory-traversal is possible.
    media_type: str | None = None
    if filename.suffix == ".js":
        # Force text/javascript for .js files - Circumvent faulty system configuration
        media_type = "application/javascript"
    if filename.is_file() and filename.is_relative_to(uibase):
        return FileResponse(str(filename), media_type=media_type)

    index_file = uibase / "index.html"
    if not index_file.is_file():
        return FileResponse(str(uibase.parent / "fallback_file.html"))
    # Fall back to index.html, as indicated by vue router docs
    html = index_file.read_text(encoding="utf-8", errors="ignore")
    return HTMLResponse(_inject_overlay(html))
