from ..quality import data_quality
from ._common import parse_args

if __name__ == "__main__":
    cfg, work_date = parse_args()
    print(data_quality(cfg, work_date))
