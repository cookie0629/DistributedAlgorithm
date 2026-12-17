@echo off
cd /d "%~dp0"
title Raft - Phone
python -m raft_election.phone
if errorlevel 1 pause
