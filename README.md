# SyncBridge Native (Android Kotlin + Jetpack Compose 完全版)

Web版 SyncBridge の主要機能をすべて Android ネイティブアプリ（Kotlin + Jetpack Compose）として移植し、外部 SD カードや大容量フォルダ向けに最適化したプロジェクトです。

## Web版との機能・アーキテクチャ対比
- **SAF 高速スキャン（`DocumentFile` 非使用）**: `DocumentsContract.buildChildDocumentsUriUsingTree` に対して `ContentResolver.query` を直接発行し、ディレクトリ構造を高速走査します。
- **FileChannel + `ByteBuffer.allocateDirect()` プール**: `ContentResolver.openFileDescriptor()` から `FileChannel` を開き、オフヒープのダイレクトバッファ（最大 96MB プール）を再利用して GC とヒープコピーを抑制します。
- **単一 I/O スレッド × 4並列通信（プロデューサー・コンシューマー構成）**:
  - 受信側: 4本の OkHttp WebSocket レーン（Producer）→ 80MB ステージング（56MB で一時停止／28MB で再開＋デッドロック解除）→ 単一書込スレッド（Consumer）
  - 送信側: 単一読込スレッド（Producer・小ファイルは `SBAT` フレームへ自動バッチ化）→ 48MB ダイレクトバッファキュー → 4並列通信レーン（Consumer）
- **書込後 SHA-256 ダイレクト検証**: `FileChannel.read(directBuffer)` から `MessageDigest.update(ByteBuffer)` へ直接流し込んで検証し、不一致ファイルはマニフェスト未登録として再コピー対象化します。
- **完全なアプリ機能一式**:
  - 3タブUI（ワークスペース / 同期履歴 / 詳細ログ）
  - 端末検出・ペア承認・自動接続カップリング・役割入替
  - 保存済み SAF フォルダのワンタップ復元（永続URI権限）
  - 差分プレビュー・削除同期/ハッシュ検証/隠しファイル除外オプション
  - メモリ内2画面フォルダツリー（チェックボックスでのフォルダ選択コピー）
  - Foreground Service (`dataSync`) + WakeLock / Wi-Fi ロック / バッテリー最適化除外ガイド

## スマホだけ（GitHub Actions）で APK を作る手順
1. スマホのブラウザで `https://github.com/signup` を開き、無料の GitHub アカウントを作成します。
2. GitHub で **New repository** から新しいリポジトリを作成します。
3. ダウンロードした `syncbridge-android-native.zip` をスマホ上で解凍します。
4. リポジトリ画面の **uploading an existing file**（PC版サイト表示推奨）から、解凍した中身一式（`.github`, `app`, `build.gradle.kts`, `settings.gradle.kts` など）をルートへアップロードして **Commit changes** します。
5. 上部の **Actions** タブを開くと **Build Android APK** が自動実行されます（完了まで数分）。
6. 実行完了後、**Artifacts** の **`syncbridge-native-debug-apk`** をタップしてダウンロードし、`.apk` をスマホにインストールしてください。

## PC（Android Studio）でビルドする場合
1. 解凍したフォルダを Android Studio（Ladybug 以降推奨）の **Open** から開きます。
2. Gradle Sync 完了後、**Build > Build Bundle(s) / APK(s) > Build APK(s)** を実行して `app-debug.apk` を生成します。
