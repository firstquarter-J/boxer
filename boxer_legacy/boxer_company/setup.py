import sys
from tempfile import TemporaryDirectory

from setuptools import setup


if __name__ == "__main__":
    # wheel은 이전 빌드의 삭제된 모듈을 복사하지 않도록 전용 임시 폴더에서 만든다.
    if "bdist_wheel" in sys.argv[1:]:
        with TemporaryDirectory(prefix="boxer-wheel-") as staging:
            setup(script_name="setup.py", options={"build": {"build_base": staging}})
    else:
        setup(script_name="setup.py")
