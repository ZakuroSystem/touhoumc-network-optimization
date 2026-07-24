# TouhouMC Network Optimization

Minecraft 1.21.11向けのFabricクライアントModです。対応するPurpur Forkサーバーと連携し、チャンクデータをローカルへ安全にキャッシュすることで、再訪時のダウンロード量を削減します。

## 主な機能

- SHA-256ハッシュツリーによるキャッシュ検証
- フル転送・差分転送・キャッシュHITへの対応
- クライアントライティング
- 対応サーバーによる拡張描画距離
- 通信使用量・節約量を表示するHUD（対応サーバー接続時は既定で有効）
- 接続単位で分離されたローカルキャッシュ
- サイズ制限、タイムアウト、適用順序検証による異常データ対策

## 対応環境

- Minecraft `1.21.11`
- Fabric Loader `0.19.3`以上
- Fabric API `0.141.4+1.21.11`以上
- Chunk Cache Protocol `1.5`対応のTouhouMC/Purpurサーバー

サーバー側の対応機能がない場合、このModのChunk Cache機能は有効になりません。

## 統計表示

```text
/purpurnetstats
/purpurnetstats hud
```

受信量、キャッシュなしの場合の推定受信量、節約量・節約率、送信量、実使用量、HIT・差分・フル転送回数を確認できます。

統計はChunk Cacheプロトコルが扱うチャンクデータが対象です。Minecraft接続全体の通信量ではありません。

## ビルド

Windows:

```powershell
.\gradlew.bat clean test build
```

Linux/macOS:

```bash
./gradlew clean test build
```

生成物は `build/libs/` に出力されます。

## ライセンス

[GNU Affero General Public License v3.0](LICENSE)
