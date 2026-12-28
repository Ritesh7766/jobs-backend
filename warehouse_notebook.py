# Databricks notebook source
import sys
from pathlib import Path
sys.path.insert(0,str(Path.cwd()))
from src.warehouse import run

dbutils.widgets.text("catalog","workspace")
dbutils.widgets.text("schema","job_intelligence_v2")
dbutils.widgets.text("batch_id","")
run(spark,dbutils.widgets.get("catalog"),dbutils.widgets.get("schema"),dbutils.widgets.get("batch_id"))
