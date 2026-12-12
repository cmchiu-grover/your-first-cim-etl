from ..simulate import simulate_sources
from ._common import parse_args

if __name__ == "__main__":
    cfg, work_date = parse_args()
    print(simulate_sources(cfg, work_date))
