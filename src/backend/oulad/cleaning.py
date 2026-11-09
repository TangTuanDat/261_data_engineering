"""Cleaning functions shared by the Silver batch job and the streaming job.

Both branches call the same DataFrame functions, so each rule is written once
(report: architect.tex, Lambda-plus-medallion design).
"""

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from oulad.schemas import MISSING_TOKEN


def missing_to_null(col: Column) -> Column:
    """Map OULAD's '?' marker and empty strings to null."""
    return F.when(F.trim(col).isin(MISSING_TOKEN, ""), None).otherwise(col)


def dedupe_daily_clicks(vle_clicks: DataFrame) -> DataFrame:
    """Collapse duplicate (student, module, presentation, site, date) rows, summing sum_click
    and keeping the source row count as n_source_rows (check C2)."""
    raise NotImplementedError


def drop_after_unregistration(vle_clicks: DataFrame, registrations: DataFrame) -> DataFrame:
    """Exclude clicks dated after the student's unregistration date from engagement metrics."""
    raise NotImplementedError
