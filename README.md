# GitHub Pages 정적 데모 (`pages/`)

이 폴더는 서버 없이 **브라우저(Pyodide)** 에서 시뮬레이터를 실행하기 위한 **최소 배포 번들**입니다.
연구 문서(`docs/`, `EXPERIMENT_LOG.md`, `REVIEW_PACKAGE.md`), 논문 PDF, 실험 결과 CSV(`output/`), 실보드 코드(`board/`)는 포함되지 않습니다.

## 포함된 파일
- `index.html` — Pyodide 로더가 적용된 웹 UI
- `presets.py` — 프리셋 생성 및 CSV 변환 진입점
- `sim/` — 시뮬레이터 핵심 모듈(`__init__.py`, `models.py`, `task_manager.py`, `engine.py`, `visualizer.py`)
- `.nojekyll` — GitHub Pages 정적 파일 서빙 설정

## 재생성 방법
원본 `sim/` 또는 `web/index.html`을 수정한 뒤 프로젝트 루트에서 실행합니다.

```bash
python3 build_pages.py
```

## 로컬 미리보기
Pyodide는 `fetch()`로 `.py` 파일을 읽으므로, `file://` 대신 로컬 정적 서버로 확인하세요.

```bash
python3 -m http.server 8000 --directory pages
# 브라우저에서 http://localhost:8000 열기
```

## GitHub Pages 배포 (연구 자료는 비공개 유지)
1. 현재 저장소는 **Private**으로 유지합니다.
2. GitHub에 **데모 전용 Public 저장소**(예: `vxworks-timing-sim-demo`)를 새로 만듭니다.
3. 이 `pages/` 폴더의 내용만 새 저장소 루트에 푸시합니다.
4. 새 저장소의 **Settings → Pages → Branch: `main` / `/ (root)`** 로 설정하면 몇 분 뒤 공개 URL이 생성됩니다.

> **참고**: 브라우저에서 Python을 직접 실행하므로 `sim/*.py` 코드는 방문자가 열람할 수 있습니다. 알고리즘 코드까지 비공개로 유지하려면 Render/Railway/Fly.io 같은 서버 배포를 사용하세요.
