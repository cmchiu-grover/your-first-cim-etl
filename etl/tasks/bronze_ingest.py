from ..bronze import bronze_ingest
from ._common import parse_args

if __name__ == "__main__":
    cfg, work_date = parse_args()
    print(bronze_ingest(cfg, work_date))
