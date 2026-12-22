from pathlib import Path

# 두 버전이 함께 있는 체크아웃에서만 기존 설정과 상태를 저장소 루트에서 읽는다.
# 코어를 단독으로 설치하면 상위 폴더의 .env나 권한 파일을 참조하지 않는다.
PROJECT_ROOT = Path(__file__).resolve().parents[2]
if PROJECT_ROOT.name == "boxer_legacy" and (PROJECT_ROOT.parent / ".git").exists():
    PROJECT_ROOT = PROJECT_ROOT.parent
