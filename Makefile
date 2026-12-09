.PHONY: setup jars udf up submit bench down logs clean

# 从零到作业运行：依赖 → UDF → 镜像/容器 → 提交
setup: jars udf up submit

jars:
	bash scripts/fetch-jars.sh

udf:
	bash scripts/build-udf.sh

up: udf
	docker compose up -d --build

submit:
	bash scripts/run-pipeline.sh

bench:
	.venv/bin/python scripts/benchmark.py --tps 200 --duration 180

down:
	docker compose down

logs:
	docker compose logs -f --tail=100

clean:
	docker compose down -v
