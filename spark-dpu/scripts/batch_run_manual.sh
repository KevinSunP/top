#!/bin/bash

BASELINE=dpuagent
WORKLOAD=distinct

# bash ./scripts/run.sh base ${WORKLOAD}
# bash ./scripts/run.sh base ${WORKLOAD}
# bash ./scripts/run.sh base ${WORKLOAD}
# bash ./scripts/run.sh base ${WORKLOAD}
# bash ./scripts/run.sh base ${WORKLOAD}

bash ./scripts/run.sh ${BASELINE} ${WORKLOAD}
bash ./scripts/run.sh ${BASELINE}nobuild ${WORKLOAD}
bash ./scripts/run.sh ${BASELINE}nobuild ${WORKLOAD}
bash ./scripts/run.sh ${BASELINE}nobuild ${WORKLOAD}
bash ./scripts/run.sh ${BASELINE}nobuild ${WORKLOAD}
