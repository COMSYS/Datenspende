# COMSYS Datenspende

The marketplace repository for the COMSYS Datenspende (powercollect-hacs)
integration. For more information, see the
[website](https://datenspende.comsys.rwth-aachen.de).

## Releases

### 0.4.0

- Allow for using an existing household instead of creating a new one when
  adding the integration.
- Meters deleted in the web dashboard now show up as a repair issue in Home
  Assistant, where you can remove them from the integration.
- New meters are automatically registered as AC or DC.
- Added a German translation.
- Readings waiting to be submitted are now saved when the integration reloads.
- Added a development environment with a configurable server address.

## Development

The development environment runs Home Assistant in a Docker container with the
official image. The `custom_components` directory is mounted in the container.

| Task                  | Command                                       |
| --------------------- | --------------------------------------------- |
| Start                 | `docker compose up -d`                        |
| Load code changes     | `docker compose restart`                      |
| Show the log          | `docker compose logs -f`                      |
| Stop                  | `docker compose down`                         |
| Update Home Assistant | `docker compose pull && docker compose up -d` |

The web interface is at http://localhost:8123.

To use a PowerCollect server other than the production server, set
`POWERCOLLECT_BASE_URL` in a `.env` file next to `compose.yaml`, then run
`docker compose up -d` to recreate the container:

```sh
POWERCOLLECT_BASE_URL=http://localhost:3000
```

The log shows a warning with the server URL when this override is active.

The `demo` integration gives power sensors and energy sensors for tests. Put the
configuration of your own devices in `config/packages/`.
