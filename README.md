# GPU Apps Hub

単一 GPU 環境で複数のローカル AI アプリ（LLM・画像生成・音楽生成など）を安全に共存させるための、**非同期リバースプロキシ & FIFO GPU リソース調停マネージャ**です。

各アプリの通常ポートを手前で受け取り、実行中ジョブの完了を待ってからアプリごとの最適な方法で VRAM / RAM を自動解放・切替します。

---

## 背景と解決する課題

ローカル環境で複数の生成 AI アプリ（例: LLM サーバ、ComfyUI、音楽生成ツール）を併用すると、次のような問題が起きがちです。

- **VRAM / システム RAM 競合による OOM クラッシュ**: 別アプリを起動するたびに手動で停止・モデル解放を行う必要がある
- **実行中タスクの強制中断**: 切替タイミングを誤ると、生成途中のジョブやストリーミング応答が破棄される
- **クライアント設定の煩雑さ**: 既存ツールや WebUI・CLI の接続先ポートを変えずに透過的に調停したい

**GPU Apps Hub** は、リバースプロキシ層と調停スケジューラ層を統合することで、クライアント側は普段どおりのポート・コマンドのまま GPU の排他制御と自動切替を実現します。

---

## アーキテクチャ

```mermaid
flowchart LR
    Client["WebUI / API Client / CLI (shims)"]

    subgraph Hub["GPU Apps Hub (hub.py)"]
        ProxyA["Proxy :8080"]
        ProxyB["Proxy :8188"]
        ProxyC["Proxy :23765"]
        Control["Control API & Dashboard :17900"]
        Coord["GpuCoordinator\n(FIFO Queue / Idle Wait / Release / Auto-Start)"]
    end

    BackendA["Strata Backend :18080\n(strata_unload)"]
    BackendB["ComfyUI Backend :18188\n(comfyui_free)"]
    BackendC["ACE Music Backend :12376\n(acemusic_stop)"]

    Client --> ProxyA & ProxyB & ProxyC & Control
    ProxyA & ProxyB & ProxyC & Control --> Coord
    Coord --> BackendA & BackendB & BackendC
```

---

## 主な機能

- **透過リバースプロキシ（HTTP / SSE / WebSocket）**
  - 各アプリの標準ポート（フロント）から裏ポート（バックエンド）へ中継し、LLM の SSE ストリーミングや ComfyUI の WebSocket 通信をそのまま通します。
- **厳密な FIFO キュー & グレースフル切替**
  - 別アプリが推論・生成中の場合は即座に退避せず、in-flight カウンタと各バックエンドの状態 API（`/status`, `/queue`, `ps --json`）をポーリングして処理完了後にリソースを解放します。
  - 同一アプリ宛ての連続リクエストはバッチでまとめて処理し、別アプリ間の順序は厳密な FIFO を維持します。
- **読み取り専用リクエストの非割り込み通過**
  - ComfyUI の `/object_info` 取得や WebSocket 接続、起動済み ACE Music への GET などは他アプリの GPU 利用を妨げずに透過します。
- **アプリ特性別のリソース解放アダプタ**
  - `strata_unload`: サーバプロセスは維持したまま `POST /unload` でモデルのみ解放（次回利用時に自動 / `POST /load` で復帰）
  - `comfyui_free`: `POST /free`（`unload_models` / `free_memory`）で VRAM・RAM を解放（dirty 状態管理により不要な重複呼び出しを抑制）
  - `acemusic_stop`: サービス停止による完全解放とオンデマンド起動
- **Web ダッシュボード & 安全キルスイッチ**
  - `http://127.0.0.1:17900/` から各アプリの状態確認、非同期起動、リソース解放、安全停止・強制停止を実行可能。
  - 停止時はプロセス名・コマンドラインのマーカー照合（`matches_app_marker`）を行い、無関係な PID の誤終了を防止します。
  - 状態変更系 API には `Origin` ヘッダ検証を実装し、外部サイト経由の CSRF リクエストを拒否します。
- **CLI & PATH Shim（標準ライブラリのみ）**
  - `hub_cli.py` は外部依存なし（Python 標準ライブラリのみ）で動作し、`shims/*.cmd` を `PATH` に通すことで既存 CLI から透過的にキュー待機（NDJSON 進捗表示）・リース管理を利用できます。
- **Windows 自動起動スクリプト**
  - `autostart.ps1` により Windows タスクスケジューラへのログオン時自動起動の登録・解除・状態確認を行えます。

---

## ディレクトリ構成

```text
.
├── hub.py               # リバースプロキシ・FIFO 調停スケジューラ・Control API / Web UI
├── hub_cli.py           # CLI クライアント & PATH shim バックエンド（標準ライブラリのみ）
├── config.example.json  # 設定ファイルテンプレート（コピーして config.json を作成）
├── start_hub.bat        # Windows 向け手動起動バッチ
├── autostart.ps1        # Windows タスクスケジューラ登録 / 解除 / 状態確認
├── shims/               # CLI 透過ラップ用 Windows コマンドシム
│   ├── gpu-hub.cmd
│   ├── strata.cmd
│   ├── comfyui.cmd
│   └── acemusic.cmd
├── tests/
│   └── test_hub.py      # モック HTTP / SSE / WebSocket サーバによる E2E テスト
└── requirements.txt
```

---

## クイックスタート

### 1. 必要環境

- Python 3.10 以上
- Windows（プロセス終了・タスクスケジューラ登録・`.cmd` シムは Windows 向け。プロキシ・調停コア自体はクロスプラットフォーム動作）

### 2. 依存パッケージのインストール

```bash
pip install -r requirements.txt
```

### 3. 設定ファイルの作成

テンプレートをコピーし、ご自身のローカル環境に合わせてパスやポートを編集してください（`config.json` は `.gitignore` 対象です）。

```powershell
Copy-Item config.example.json config.json
```

### 4. 起動

```bash
python hub.py
```

または Windows では `start_hub.bat` を実行します。起動後、ブラウザでダッシュボードにアクセスできます。

- ダッシュボード: `http://127.0.0.1:17900/`

### 5. Windows ログオン時自動起動（任意）

```powershell
# 登録
.\autostart.ps1 install

# 状態確認
.\autostart.ps1 status

# 解除
.\autostart.ps1 uninstall
```

---

## CLI / PATH Shim の使い方

`shims/` ディレクトリを `PATH` の先頭に追加すると、`gpu-hub` コマンドおよび各アプリの透過シムが利用できます。

```bash
# 状態確認（--probe で各バックエンドの到達性・ビジー状態も確認）
gpu-hub status --probe

# ブラウザでダッシュボードを開く
gpu-hub ui

# アプリの非同期起動 / リソース解放 / 停止
gpu-hub start comfyui
gpu-hub release all
gpu-hub kill strata
gpu-hub kill strata --force

# GPU 取得（キュー待機進捗を stderr に表示）
gpu-hub acquire acemusic
```

---

## Control API

デフォルトでは `http://127.0.0.1:17900` で待ち受けます。

| Method | Endpoint | 説明 |
| --- | --- | --- |
| `GET` | `/` | Web 管理ダッシュボード（HTML） |
| `GET` | `/status?probe=1` | アクティブアプリ・キュー・各アプリ状態を JSON で取得 |
| `POST` | `/acquire` | GPU を FIFO キューで取得（NDJSON で待機進捗と `lease_id` を返却） |
| `POST` | `/release_lease` | CLI リースを解放 |
| `POST` | `/release` | 指定アプリまたは `all` の VRAM/RAM を解放 |
| `POST` | `/start` | 指定アプリをバックグラウンドで起動 / 再ロード |
| `POST` | `/stop` | 指定アプリまたは `all` を安全停止（`force: true` で強制停止） |

---

## テスト

モックの HTTP / SSE / WebSocket バックエンドを用いた統合テストが同梱されています。実 GPU や実アプリなしで実行できます。

```bash
python -m unittest discover -s tests -v
```

主な検証項目:
- 読み取り専用リクエスト・WebSocket 接続による非割り込み通過
- Strata → ComfyUI → ACE Music → Strata の切替サイクルと重複解放抑止
- SSE ストリーミング処理中の待機・キュー進捗イベント（NDJSON）・リース解放
- ダッシュボード配信、`Origin` ヘッダによる CSRF 拒否、プロセスマーカー照合、非同期起動 API

---

## セキュリティ・運用上の前提

- ローカル単一ホスト（`127.0.0.1`）での利用を前提としています。外部ネットワークへ公開する場合は、別途認証・TLS 終端を導入してください。
- `config.json` や `logs/` にはマシン固有のパスや実行ログが含まれるため、`.gitignore` によりバージョン管理から除外しています。

## ライセンス

[MIT License](LICENSE)
