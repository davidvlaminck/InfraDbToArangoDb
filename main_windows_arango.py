import logging
from pathlib import Path

from API.auth.enums import Environment, AuthType
from DBPipelineController import DBPipelineController

logging.basicConfig(
    format='%(asctime)s %(levelname)-8s %(message)s',
    level=logging.INFO,
    datefmt='%Y-%m-%d %H:%M:%S')


if __name__ == '__main__':
    settings_path = Path(__file__).parent.parent / 'config' / 'settings_arangodb.json'

    # 🚀 Connect to ArangoDB using DBPipelineController
    controller = DBPipelineController(settings_path=settings_path, auth_type=AuthType.COOKIE, env=Environment.PRD, cookie='a50eacfd42e4449ea75a74d9b52533b5')
    try:
        controller.run()
    finally:
        controller.close()
        