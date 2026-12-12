from ..silver import silver_transform
from ._common import parse_args

if __name__ == "__main__":
    cfg, work_date = parse_args()
    print(silver_transform(cfg, work_date))
