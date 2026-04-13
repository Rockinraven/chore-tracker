#!/bin/bash
cd "$(dirname "$0")"
source venv/bin/activate
FLASK_DEBUG=0 python app.py
