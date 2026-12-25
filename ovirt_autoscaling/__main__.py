"""The service: API and controller in one process (`ovirt-autoscaling`, `python -m ovirt_autoscaling`)"""
import uvicorn

from ovirt_autoscaling import config


def main() -> None:
    if config.API_RELOAD:
        # reload needs an import string
        uvicorn.run("ovirt_autoscaling.api.app:app", host=config.API_HOST, port=config.API_PORT, reload=True)
        return
    from ovirt_autoscaling.api.app import app

    # Passing the app object keeps a single module (and controller) instance
    uvicorn.run(app, host=config.API_HOST, port=config.API_PORT)


if __name__ == "__main__":
    main()
