# Test an image editor with Docker Compose

The local Python editor receives a prompt and the source PNG. Vigilo keeps
the expected image private and compares the returned pixels with
[Image Exact](../../evaluators/image-exact/README.md). No model is required.

| Source | Expected after a clockwise quarter turn |
| --- | --- |
| ![A four by three grid of colored tiles](source.png) | ![The rotated grid with the red tile at top right](clockwise.png) |

From the repository root, complete the [Compose quickstart](https://agentvigilo.com/docs/guides/getting-started#docker-compose-quickstart)
to initialize the database. Start the editor and open the coordinator shell.

```sh
docker compose --env-file infra/dev/.env.single -f infra/dev/docker-compose.single.yml -f infra/dev/docker-compose.image.yml up -d
docker compose --env-file infra/dev/.env.single -f infra/dev/docker-compose.single.yml -f infra/dev/docker-compose.image.yml exec coordinator bash
```

Inside the shell, install Image Exact, then publish the [dataset](dataset.yaml) and both PNGs together.

```sh
cargo run --locked -p vigilo -- evaluator official vigilo/image-exact:0.1.0 install
cargo run --locked -p vigilo -- dataset upload --input-file example/image-edit/dataset.yaml --input-format yaml --storage-config infra/dev/storage.toml
```

Use `data.id` from the upload for `UPLOAD_ID`, then `data.run_id` from creation for `RUN_ID`.

```sh
cargo run --locked -p vigilo -- run create --profile-file example/image-edit/profile.yaml --dataset-upload-id UPLOAD_ID
cargo run --locked -p vigilo -- run RUN_ID watch --timeout-seconds 900
cargo run --locked -p vigilo -- run RUN_ID results
```

Expect one passing execution and a passing gate. To see a failure without
uploading the case again, point a copy of the profile at a different edit.

```sh
sed 's|8080/edit|8080/wrong|' example/image-edit/profile.yaml > /tmp/wrong.yaml
cargo run --locked -p vigilo -- run create --profile-file /tmp/wrong.yaml --dataset-upload-id UPLOAD_ID
```

Watch the new run. Both `/wrong` and `/unchanged` produce valid images with a
binary `false` score. `/malformed` returns invalid image bytes and `/missing`
returns an empty body. These fail the gate as errors.

To try all three rotations, preview the case IDs and upload [bundled.yaml](bundled.yaml).

```sh
cargo run --locked -p vigilo -- evaluator vigilo/image-exact:0.1.0 collection rotation case list
cargo run --locked -p vigilo -- dataset upload --input-file example/image-edit/bundled.yaml --input-format yaml --storage-config infra/dev/storage.toml
```

Use the new upload ID to check the signed source and run the original profile.

```sh
cargo run --locked -p vigilo -- dataset UPLOAD_ID source list --storage-config infra/dev/storage.toml
cargo run --locked -p vigilo -- run create --profile-file example/image-edit/profile.yaml --dataset-upload-id UPLOAD_ID
```

Expect three passing executions. The first upload still contains only the
local case. The editor accepts only the sample
64 × 48 unfiltered RGB PNG layout and the supplied instructions. Replace the
URL in [profile.yaml](profile.yaml) to test your own service.

Exit the shell and stop the services from the host.

```sh
docker compose --env-file infra/dev/.env.single -f infra/dev/docker-compose.single.yml -f infra/dev/docker-compose.image.yml down
```
