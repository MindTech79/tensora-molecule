# TENSORA Backend — architecture migration baseline

Version baseline: 3.2.0  
Architecture package revision: 3.2.1

## Run locally

```bash
pip install -r requirements.txt
uvicorn main:app --host 0.0.0.0 --port 10000
```

## Current migration state

- `main.py` is now the stable ASGI entry point.
- `app/legacy.py` preserves the v3.2.0 API implementation and endpoint contracts.
- `tests/test_app_smoke.py` checks application metadata and critical route registration.
- The numerical routine previously labelled DMRG is now described honestly as a classical
  Lanczos exact-sector calculation. It is **not** an MPS/DMRG tensor-network implementation.
- Quantum hardware verification remains explicitly unverified.

## Important limitations

This is the first safe architecture migration step, not a completed scientific rewrite.
The chemistry, docking, ledger, authentication, storage, and scientific engines still need
separate remediation and independent tests. Do not deploy as production-ready solely on
the basis of this structural change.
