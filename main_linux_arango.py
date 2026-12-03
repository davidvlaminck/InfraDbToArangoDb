import logging
from pathlib import Path

from API.auth.enums import Environment, AuthType
from DBPipelineController import DBPipelineController

log_file = Path(__file__).parent / 'sync_run.log'
file_handler = logging.FileHandler(log_file, mode='a', encoding='utf-8')
file_handler.setFormatter(logging.Formatter('%(asctime)s %(levelname)-8s %(message)s', datefmt='%Y-%m-%d %H:%M:%S'))
console_handler = logging.StreamHandler()
console_handler.setFormatter(logging.Formatter('%(asctime)s %(levelname)-8s %(message)s', datefmt='%Y-%m-%d %H:%M:%S'))

root_logger = logging.getLogger()
root_logger.setLevel(logging.INFO)
root_logger.addHandler(file_handler)
root_logger.addHandler(console_handler)


if __name__ == '__main__':
    settings_path = Path(__file__).parent.parent / 'config' / 'settings_arangodb.json'

    # 🚀 Connect to ArangoDB using DBPipelineController
    controller = DBPipelineController(settings_path=settings_path, auth_type=AuthType.JWT, env=Environment.PRD)
    try:
        controller.run()
    finally:
        controller.close()