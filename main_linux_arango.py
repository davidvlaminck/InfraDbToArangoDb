import logging
import datetime
from pathlib import Path

from API.auth.enums import Environment, AuthType
from DBPipelineController import DBPipelineController

start_ts = datetime.datetime.now()
log_file = Path(__file__).parent / f'sync_run_{start_ts.strftime("%Y%m%d_%H%M%S")}.log'
file_handler = logging.FileHandler(log_file, mode='w', encoding='utf-8')
file_handler.setFormatter(logging.Formatter('%(asctime)s %(levelname)-8s %(message)s', datefmt='%Y-%m-%d %H:%M:%S'))
console_handler = logging.StreamHandler()
console_handler.setFormatter(logging.Formatter('%(asctime)s %(levelname)-8s %(message)s', datefmt='%Y-%m-%d %H:%M:%S'))

root_logger = logging.getLogger()
root_logger.setLevel(logging.INFO)
root_logger.addHandler(file_handler)
root_logger.addHandler(console_handler)


if __name__ == '__main__':
    settings_path = Path(__file__).parent.parent / 'config' / 'settings_arangodb.json'

    logging.info("=" * 60)
    logging.info("=== Starting ArangoDB sync pipeline ===")
    logging.info(f"Start time: {start_ts.isoformat()}")
    logging.info(f"Log file: {log_file.name}")
    logging.info("=" * 60)

    # 🚀 Connect to ArangoDB using DBPipelineController
    controller = DBPipelineController(settings_path=settings_path, auth_type=AuthType.JWT, env=Environment.PRD)
    try:
        controller.run()
    finally:
        controller.close()