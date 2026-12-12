from ..gold import gold_publish
from ._common import parse_args

if __name__ == "__main__":
    cfg, work_date = parse_args()
    print(gold_publish(cfg, work_date))
