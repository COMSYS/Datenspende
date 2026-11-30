# COMSYS Datenspende

The HACS repository for the COMSYS Datenspende (powercollect-hacs) integration.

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

The `demo` integration gives power sensors and energy sensors for tests. Put the
configuration of your own devices in `config/packages/`.
