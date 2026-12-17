@echo off
cd /d "%~dp0"
for %%N in (n1 n2 n3) do start "Raft %%N" python -m raft_election --node-id %%N --config configs/cluster.json
