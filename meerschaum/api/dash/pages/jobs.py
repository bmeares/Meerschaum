#! /usr/bin/env python3
# vim:fenc=utf-8

"""
The Jobs page (`/dash/jobs`): persistent jobs and the console's runs, one tab each
(`/dash/runs` opens the Runs tab), and one job's page at `/dash/jobs/{name}`. Each is built per
URL by `callbacks/jobs.py`.
"""

from meerschaum.api import CHECK_UPDATE
from meerschaum.utils.packages import import_html, import_dcc

html, dcc = import_html(check_update=CHECK_UPDATE), import_dcc(check_update=CHECK_UPDATE)

from meerschaum.api.dash.components import download_logs, build_pages_navbar
from meerschaum.api.dash.job_logs import job_logs_modal

layout = [
    build_pages_navbar(),
    dcc.Location('job-location'),
    html.Div(id='job-output-div'),
    download_logs,
    job_logs_modal,
]
