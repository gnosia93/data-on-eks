"""Ray 드라이버 스크립트 공용 실행 래퍼.

Ray 2.61 + pyarrow 25 에서 S3 를 읽은 드라이버 프로세스는 main() 이 끝난 뒤
파이썬 인터프리터 종료 단계(AWS SDK / Arrow S3 finalize)에서 멈춰 버린다.
그러면 RayJob 이 영원히 RUNNING 으로 남으므로, 결과를 flush 한 뒤 os._exit() 로 바로 종료한다.
예외가 나도 traceback 을 남기고 종료 코드 1 로 끝나서 RayJob / Airflow 태스크가 FAILED 가 된다.
"""

import os
import sys
import traceback
from collections.abc import Callable


def run(main: Callable[[], None]) -> None:
    code = 0
    try:
        main()
    except SystemExit as e:
        code = e.code if isinstance(e.code, int) else 1
    except BaseException:
        traceback.print_exc()
        code = 1
    finally:
        sys.stdout.flush()
        sys.stderr.flush()
        os._exit(code)
