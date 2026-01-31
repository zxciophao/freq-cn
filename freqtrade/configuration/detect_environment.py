import os


def running_in_docker() -> bool:
    """
    Check if we are running in a docker container
    中文：检查我们是否在 docker 容器中运行
    """
    return os.environ.get("FT_APP_ENV") == "docker"
