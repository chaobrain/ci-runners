"""验证机构 Slurm 节点能够运行 Python CPU 作业。"""

import os
from socket import gethostname


def Task_Run():
    print(f"Slurm Job ID  {os.environ.get('SLURM_JOB_ID', '未知')}")
    print(f"计算节点      {gethostname()}")
    print(f"CPU 平方和    {sum(number * number for number in range(1, 10_001))}")


if __name__ == "__main__":
    Task_Run()
