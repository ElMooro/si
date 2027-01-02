import sys; sys.path[:0]=["main/aws/shared","main/aws/lambdas/justhodl-copp-gate/source"]
from common import *
import importlib.util as u
sp=u.spec_from_file_location("cgl","main/aws/lambdas/justhodl-copp-gate/source/lambda_function.py"); L=u.module_from_spec(sp); sp.loader.exec_module(L)
print(json.dumps(L.lambda_handler())[:900])
