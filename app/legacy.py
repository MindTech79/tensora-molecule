"""
TENSORA backend — v3.2.0 (job-scoped MD/PDF export)

Changes vs v3.1.2:
- NEW: POST /api/v1/jobs/export.md  — Markdown export of the CURRENT JOB
  (target SMILES, drug SMILES, similarity, docking prep, DMRG, CHSH, notes)
- NEW: POST /api/v1/jobs/export.pdf — PDF (PDF 1.4, dependency-free) of the
  CURRENT JOB, same content as the Markdown export.
- NEW: JobExportRequest model.
- The old /api/v1/ledger/export.md and /api/v1/ledger/export.pdf remain
  available as session/ledger-level audit artifacts (not called by the
  frontend buttons anymore).
- Everything else (CHSH S~2.77, DMRG E0=-2.236068, honesty tiers, patent
  provenance) unchanged.
"""
from __future__ import annotations

import os
import re
import json
import math
import random
import hashlib
import logging
import sqlite3
import threading
import tempfile
import time as _time
import uuid
from pathlib import Path
from datetime import datetime, timezone
from typing import Any, Optional, Tuple

import httpx
from fastapi import FastAPI, HTTPException, Header, Depends
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import Response, PlainTextResponse
from pydantic import BaseModel, Field

try:
    from rdkit import Chem
    from rdkit.Chem import Descriptors, rdMolDescriptors, rdFingerprintGenerator, AllChem
    from rdkit.Chem.Draw import rdMolDraw2D
    RDKIT_AVAILABLE = True
except Exception:
    Chem = Descriptors = rdMolDescriptors = rdFingerprintGenerator = AllChem = rdMolDraw2D = None
    RDKIT_AVAILABLE = False

try:
    from vina import Vina
    VINA_AVAILABLE = True
except Exception:
    Vina = None
    VINA_AVAILABLE = False

logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"))
logger = logging.getLogger("tensora")

APP_VERSION = "3.2.0"
APP_NAME = "TENSORA Molecular Research API"
UTC = timezone.utc

PATENT_NUMBER = "SA 2026/05142"
PATENT_TITLE = (
    "ADAPTIVE LEARNING ECOSYSTEM WITH INTEGRATED SAFETY MONITORING "
    "AND OPTIONAL QUANTUM-SECURE VERIFICATION"
)
PATENT_APPLICANT = "MINDTECH INDUSTRIES (PTY) LTD"
PATENT_INVENTOR = "MDLULI, Llewelyn Khulumani"
PATENT_AGENT = "ENSafrica (P4240ZA00/AB/mj)"
PATENT_FILING_DATE = "12 May 2026"
PATENT_PCT_DEADLINE = "12 May 2027"
PATENT_STATUS = "Provisional Filed"

IBM_KINGSTON_JOB_ID = "d8uhvl4bp3hs738628cg"
IBM_KINGSTON_PROCESSOR = "IBM Kingston (156-qubit Heron R2)"
IBM_KINGSTON_DATE = "2026-06-25"
IBM_KINGSTON_SHOTS = 1024

TSURELSON_BOUND = 2.828427
CLASSICAL_BOUND = 2.0

app = FastAPI(
    title=APP_NAME,
    description=(
        "Compatibility API for TENSORA v3.2.0. Scientific methods and verification status "
        "are exposed as implemented in this release; see / and /health for capability "
        "availability. Hardware CHSH verification remains pending."
    ),
    version=APP_VERSION,
)

allowed_origins = [o.strip() for o in os.getenv("CORS_ORIGINS", "*").split(",") if o.strip()]
app.add_middleware(
    CORSMiddleware,
    allow_origins=allowed_origins or ["*"],
    allow_credentials=False,
    allow_methods=["GET", "POST", "OPTIONS"],
    allow_headers=["Content-Type", "X-API-Key"],
)

# ==============================================================================
# Ledger
# ==============================================================================
LEDGER_DB_PATH = Path(
    os.getenv(
        "TENSORA_LEDGER_DB",
        str(Path(tempfile.gettempdir()) / "tensora_ledger.db")
    )
).expanduser()

LEDGER_DB_PATH.parent.mkdir(parents=True, exist_ok=True)
_LEDGER_LOCK = threading.Lock()


def _init_ledger():
    with sqlite3.connect(LEDGER_DB_PATH) as conn:
        conn.execute("""
            CREATE TABLE IF NOT EXISTS attestations (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                event_type TEXT NOT NULL,
                payload_digest TEXT NOT NULL,
                prev_digest TEXT NOT NULL,
                chain_digest TEXT NOT NULL,
                metadata_json TEXT NOT NULL,
                timestamp TEXT NOT NULL
            )
        """)
        conn.commit()


_init_ledger()


def utc_now() -> str:
    return datetime.now(UTC).isoformat()


def sha256_digest(payload: dict) -> str:
    return hashlib.sha256(
        json.dumps(payload, sort_keys=True, default=str).encode("utf-8")
    ).hexdigest()


def _last_chain_digest(conn) -> str:
    row = conn.execute(
        "SELECT chain_digest FROM attestations ORDER BY id DESC LIMIT 1"
    ).fetchone()
    return row[0] if row else "0" * 64


def ledger_append(event_type: str, payload: dict, metadata: dict) -> dict:
    payload_digest = sha256_digest(payload)
    metadata_json = json.dumps(metadata, sort_keys=True, default=str)
    ts = utc_now()
    with _LEDGER_LOCK:
        with sqlite3.connect(LEDGER_DB_PATH) as conn:
            prev = _last_chain_digest(conn)
            chain = hashlib.sha256(f"{prev}:{payload_digest}:{ts}".encode()).hexdigest()
            conn.execute(
                "INSERT INTO attestations (event_type, payload_digest, prev_digest, chain_digest, metadata_json, timestamp) VALUES (?,?,?,?,?,?)",
                (event_type, payload_digest, prev, chain, metadata_json, ts),
            )
            conn.commit()
            row_id = conn.execute("SELECT last_insert_rowid()").fetchone()[0]
    return {
        "id": row_id,
        "event_type": event_type,
        "payload_digest": payload_digest,
        "prev_digest": prev,
        "chain_digest": chain,
        "metadata": metadata,
        "timestamp": ts,
    }


def ledger_recent(limit: int = 25) -> list[dict]:
    with sqlite3.connect(LEDGER_DB_PATH) as conn:
        rows = conn.execute(
            "SELECT id, event_type, payload_digest, prev_digest, chain_digest, metadata_json, timestamp FROM attestations ORDER BY id DESC LIMIT ?",
            (limit,),
        ).fetchall()
    return [
        {
            "id": r[0], "event_type": r[1], "payload_digest": r[2],
            "prev_digest": r[3], "chain_digest": r[4],
            "metadata": json.loads(r[5]), "timestamp": r[6],
        }
        for r in rows
    ]


def ledger_merkle_root() -> dict:
    with sqlite3.connect(LEDGER_DB_PATH) as conn:
        rows = conn.execute(
            "SELECT chain_digest FROM attestations ORDER BY id ASC"
        ).fetchall()
    leaves = [r[0] for r in rows]
    if not leaves:
        return {"count": 0, "merkle_root": "0" * 64}
    level = leaves[:]
    while len(level) > 1:
        if len(level) % 2:
            level.append(level[-1])
        level = [
            hashlib.sha256((level[i] + level[i + 1]).encode()).hexdigest()
            for i in range(0, len(level), 2)
        ]
    return {"count": len(leaves), "merkle_root": level[0]}


# ==============================================================================
# Models
# ==============================================================================
class LegacyPredictRequest(BaseModel):
    target_smiles: str = Field(min_length=1, max_length=20000)
    drug_smiles: str = Field(min_length=1, max_length=20000)


class LigandRequest(BaseModel):
    smiles: str = Field(min_length=1, max_length=20000)
    include_canonical_smiles: bool = True


class RenderRequest(BaseModel):
    smiles: str = Field(min_length=1, max_length=20000)
    width: int = Field(default=400, ge=100, le=2000)
    height: int = Field(default=300, ge=100, le=2000)


class ConformerRequest(BaseModel):
    smiles: str = Field(min_length=1, max_length=20000)
    add_hydrogens: bool = True


class DockingRequest(BaseModel):
    receptor_pdbqt: str = Field(min_length=100, max_length=5_000_000)
    ligand_pdbqt: str = Field(min_length=30, max_length=1_000_000)
    center_x: float
    center_y: float
    center_z: float
    size_x: float = Field(gt=0, le=60)
    size_y: float = Field(gt=0, le=60)
    size_z: float = Field(gt=0, le=60)
    exhaustiveness: int = Field(default=8, ge=1, le=32)
    num_modes: int = Field(default=9, ge=1, le=20)
    cpu: int = Field(default=1, ge=1, le=8)


class PrepareRequest(BaseModel):
    ligand_smiles: str = Field(min_length=1, max_length=20000)
    receptor_pdb_id: Optional[str] = None
    receptor_pdb_text: Optional[str] = None


class PrepareReceptorRequest(BaseModel):
    receptor_pdb_text: str = Field(min_length=100, max_length=5_000_000)


class InteractionRequest(BaseModel):
    receptor_pdbqt: str = Field(min_length=100)
    ligand_pdbqt: str = Field(min_length=30)
    pose_index: int = Field(default=1, ge=1, le=20)


class ChatMessage(BaseModel):
    role: str
    content: str


class ResearchChatRequest(BaseModel):
    prompt: str = Field(min_length=1, max_length=12000)
    history: list[ChatMessage] = Field(default_factory=list)
    system_prompt: Optional[str] = None


class CHSHRunRequest(BaseModel):
    mode: str = Field(default="simulator", pattern="^(simulator)$")
    shots: int = Field(default=1024, ge=100, le=200000)
    seed: Optional[int] = None


class DMRGRequest(BaseModel):
    n_orbitals: int = Field(default=4, ge=2, le=8)
    n_electrons: int = Field(default=2, ge=1, le=8)
    bond_dim: int = Field(default=16, ge=4, le=64)
    hopping: float = Field(default=1.0, gt=0.0, le=5.0)
    n_sweeps: int = Field(default=6, ge=2, le=20)
    seed: Optional[int] = None


class JobExportRequest(BaseModel):
    """The current job being studied — NOT the session/ledger dashboard."""
    job_id: Optional[str] = None
    label: Optional[str] = None
    target_smiles: Optional[str] = None
    drug_smiles: Optional[str] = None
    similarity: Optional[float] = None
    similarity_record: Optional[dict] = None
    docking_prepare: Optional[dict] = None
    docking_run: Optional[dict] = None
    dmrg_result: Optional[dict] = None
    chsh_result: Optional[dict] = None
    notes: Optional[str] = None


# ==============================================================================
# Helpers — chemistry + PDBQT
# ==============================================================================
async def require_api_key(x_api_key: Optional[str] = Header(default=None)):
    expected = os.getenv("TENSORA_API_KEY", "").strip()
    if expected and x_api_key != expected:
        raise HTTPException(status_code=401, detail="A valid X-API-Key header is required.")


def require_rdkit():
    if not RDKIT_AVAILABLE:
        raise HTTPException(status_code=503, detail="RDKit is unavailable.")


def parse_smiles(smiles: str):
    require_rdkit()
    mol = Chem.MolFromSmiles(smiles)
    if mol is None:
        raise HTTPException(
            status_code=422,
            detail="Invalid SMILES. The structure could not be parsed by RDKit.",
        )
    return mol


def molecule_report(smiles: str, include_canonical: bool = True) -> dict[str, Any]:
    mol = parse_smiles(smiles)
    result: dict[str, Any] = {
        "valid": True,
        "input_smiles": smiles,
        "formula": rdMolDescriptors.CalcMolFormula(mol),
        "molecular_weight_g_mol": round(Descriptors.MolWt(mol), 4),
        "exact_mass_da": round(Descriptors.ExactMolWt(mol), 4),
        "logp": round(Descriptors.MolLogP(mol), 4),
        "tpsa_angstrom2": round(Descriptors.TPSA(mol), 4),
        "h_bond_donors": int(Descriptors.NumHDonors(mol)),
        "h_bond_acceptors": int(Descriptors.NumHAcceptors(mol)),
        "rotatable_bonds": int(Descriptors.NumRotatableBonds(mol)),
        "heavy_atom_count": int(mol.GetNumHeavyAtoms()),
        "formal_charge": int(Chem.GetFormalCharge(mol)),
        "calculation": "RDKit molecular descriptors",
    }
    if include_canonical:
        result["canonical_smiles"] = Chem.MolToSmiles(mol, canonical=True)
    return result


def fingerprint_similarity(smiles_a: str, smiles_b: str) -> float:
    mol_a = parse_smiles(smiles_a)
    mol_b = parse_smiles(smiles_b)
    generator = rdFingerprintGenerator.GetMorganGenerator(radius=2, fpSize=2048)
    fp_a = generator.GetFingerprint(mol_a)
    fp_b = generator.GetFingerprint(mol_b)
    from rdkit import DataStructs
    return float(DataStructs.TanimotoSimilarity(fp_a, fp_b))


_METAL_IONS = {"MG", "ZN", "CA", "MN", "FE", "CU", "CO", "NI", "NA", "K", "CL", "BR", "I"}


def _ad4_type(atom) -> str:
    sym = atom.GetSymbol().upper()
    aromatic = atom.GetIsAromatic()
    if sym == "H":
        for nb in atom.GetNeighbors():
            if nb.GetSymbol().upper() in ("N", "O", "S"):
                return "HD"
        return "H"
    if sym == "C":
        return "A" if aromatic else "C"
    if sym == "N":
        return "NA" if aromatic else "N"
    if sym == "O":
        return "OA" if aromatic else "O"
    if sym == "S":
        return "SA" if aromatic else "S"
    if sym == "P":
        return "P"
    if sym in ("F", "CL", "BR", "I"):
        return sym
    if sym in _METAL_IONS:
        return sym
    return sym


def _molblock_to_pdbqt(mol) -> str:
    require_rdkit()
    mol = Chem.AddHs(mol)
    params = AllChem.ETKDGv3()
    params.randomSeed = 0xC0FFEE
    if AllChem.EmbedMolecule(mol, params) != 0:
        raise HTTPException(422, "RDKit could not embed a 3D conformer for PDBQT generation.")
    try:
        AllChem.MMFFOptimizeMolecule(mol)
    except Exception:
        logger.warning("MMFF optimization skipped during PDBQT prep")
    AllChem.ComputeGasteigerCharges(mol)
    conf = mol.GetConformer()
    lines = []
    for atom in mol.GetAtoms():
        idx = atom.GetIdx()
        pos = conf.GetAtomPosition(idx)
        sym = atom.GetSymbol()
        ad = _ad4_type(atom)
        charge = 0.0
        try:
            charge = float(atom.GetProp("_GasteigerCharge"))
            if charge != charge:
                charge = 0.0
        except Exception:
            charge = 0.0
        lines.append(
            f"ATOM  {idx+1:5d} {sym:<2s} LIG L   1    "
            f"{pos.x:8.3f}{pos.y:8.3f}{pos.z:8.3f}  1.00  0.00    {charge:6.3f} {ad:<2s}"
        )
    lines.append("END")
    return "\n".join(lines)


def _load_receptor_mol_from_pdb(pdb_text: str):
    cleaned_lines = []
    dropped_waters = 0
    dropped_altlocs = 0
    kept_metals = 0
    for line in pdb_text.splitlines():
        if line.startswith("ATOM"):
            resname = line[17:20].strip().upper()
            if resname in ("HOH", "WAT"):
                dropped_waters += 1
                continue
            altloc = line[16].strip()
            if altloc not in ("", "A"):
                dropped_altlocs += 1
                continue
            cleaned_lines.append(line)
        elif line.startswith("HETATM"):
            elem = (line[76:78].strip() or line[12:14].strip()).upper()
            if elem in _METAL_IONS:
                cleaned_lines.append(line)
                kept_metals += 1
        elif line.startswith("TER") or line.startswith("END"):
            cleaned_lines.append(line)
    if not cleaned_lines:
        raise HTTPException(422, "Receptor PDB contained no usable atoms after cleaning.")
    pdb_block = "\n".join(cleaned_lines) + "\nEND\n"
    mol = Chem.MolFromPDBBlock(pdb_block, sanitize=False, removeHs=False, proximityBonding=True)
    if mol is None:
        raise HTTPException(422, "RDKit could not parse the receptor PDB after cleaning.")
    try:
        Chem.SanitizeMol(mol)
    except Exception:
        try:
            Chem.SanitizeMol(mol, sanitizeOps=Chem.SANITIZE_ALL ^ Chem.SANITIZE_KEKULIZE)
        except Exception:
            raise HTTPException(422, "Receptor failed RDKit sanitization (malformed residues?).")
    return mol, {
        "dropped_waters": dropped_waters,
        "dropped_altlocs": dropped_altlocs,
        "kept_metals": kept_metals,
    }


def _pdb_to_receptor_pdbqt(pdb_text: str) -> Tuple[str, dict]:
    require_rdkit()
    mol, meta = _load_receptor_mol_from_pdb(pdb_text)
    existing_h = sum(1 for a in mol.GetAtoms() if a.GetSymbol() == "H")
    if existing_h == 0:
        try:
            mol = Chem.AddHs(mol, addCoords=True)
        except Exception:
            logger.warning("AddHs failed; proceeding with heavy-atom-only receptor")
    try:
        AllChem.ComputeGasteigerCharges(mol)
        AllChem.MMFFOptimizeMolecule(mol, maxIters=50)
        AllChem.ComputeGasteigerCharges(mol)
    except Exception:
        logger.warning("Gasteiger charge computation partially failed; using fallback zeros")
    conf = mol.GetConformer()
    lines = []
    serial = 0
    polar_h = 0
    for atom in mol.GetAtoms():
        idx = atom.GetIdx()
        pos = conf.GetAtomPosition(idx)
        sym = atom.GetSymbol()
        ad = _ad4_type(atom)
        charge = 0.0
        try:
            charge = float(atom.GetProp("_GasteigerCharge"))
            if charge != charge:
                charge = 0.0
        except Exception:
            charge = 0.0
        if ad == "HD":
            polar_h += 1
        atom_name = f"{sym}{idx % 1000:<3d}"[:4]
        lines.append(
            f"ATOM  {serial+1:5d} {atom_name:<4s} REC A   1    "
            f"{pos.x:8.3f}{pos.y:8.3f}{pos.z:8.3f}  1.00  0.00    {charge:6.3f} {ad:<2s}"
        )
        serial += 1
    lines.append("END")
    meta.update({
        "total_atoms": serial,
        "polar_hydrogens": polar_h,
        "preparation_method": "rdkit-gasteiger-ad4",
    })
    return "\n".join(lines), meta


def _suggest_box_from_pdb(pdb_text: str) -> dict:
    xs, ys, zs = [], [], []
    for line in pdb_text.splitlines():
        if line.startswith("ATOM") or line.startswith("HETATM"):
            try:
                xs.append(float(line[30:38]))
                ys.append(float(line[38:46]))
                zs.append(float(line[46:54]))
            except ValueError:
                continue
    if not xs:
        return {"center": [0, 0, 0], "size": [30, 30, 30]}
    cx, cy, cz = sum(xs) / len(xs), sum(ys) / len(ys), sum(zs) / len(zs)
    span = max(max(xs) - min(xs), max(ys) - min(ys), max(zs) - min(zs))
    box = max(20.0, min(60.0, span + 10.0))
    return {"center": [round(cx, 2), round(cy, 2), round(cz, 2)], "size": [box, box, box]}


def _parse_pdbqt_atoms(pdbqt: str) -> list[dict]:
    atoms = []
    for line in pdbqt.splitlines():
        if line.startswith("ATOM") or line.startswith("HETATM"):
            try:
                atoms.append({
                    "x": float(line[30:38]),
                    "y": float(line[38:46]),
                    "z": float(line[46:54]),
                    "elem": line[77:79].strip() or line[12:14].strip(),
                })
            except Exception:
                continue
    return atoms


# ==============================================================================
# CHSH simulator
# ==============================================================================
_CHSH_ANGLES = {
    "a": 0.0,
    "a'": math.pi / 2.0,
    "b": math.pi / 4.0,
    "b'": 3.0 * math.pi / 4.0,
}


def _chsh_expectation(ta: float, tb: float, noise: float = 0.0) -> float:
    return (1.0 - noise) * math.cos(ta - tb)


def _sample_counts(expected_e: float, shots: int, rng: random.Random) -> dict:
    p_same = max(0.0, min(1.0, (1.0 + expected_e) / 2.0))
    n_same = sum(1 for _ in range(shots) if rng.random() < p_same)
    n_diff = shots - n_same
    n_pp = n_same // 2 + (n_same % 2)
    n_mm = n_same - n_pp
    n_pm = n_diff // 2 + (n_diff % 2)
    n_mp = n_diff - n_pm
    return {"++": n_pp, "--": n_mm, "+-": n_pm, "-+": n_mp, "total": shots}


def _corr_from_counts(counts: dict) -> float:
    total = counts["total"]
    if total == 0:
        return 0.0
    return (counts["++"] + counts["--"] - counts["+-"] - counts["-+"]) / total


def _run_chsh_simulator(shots: int, seed: Optional[int]) -> dict:
    rng = random.Random(seed if seed is not None else 20261215)
    noise = 0.02
    settings = [
        ("ab", _CHSH_ANGLES["a"], _CHSH_ANGLES["b"]),
        ("ab'", _CHSH_ANGLES["a"], _CHSH_ANGLES["b'"]),
        ("a'b", _CHSH_ANGLES["a'"], _CHSH_ANGLES["b"]),
        ("a'b'", _CHSH_ANGLES["a'"], _CHSH_ANGLES["b'"]),
    ]
    basis_counts = {}
    expectations = {}
    for label, ta, tb in settings:
        e_true = _chsh_expectation(ta, tb, noise=noise)
        counts = _sample_counts(e_true, shots, rng)
        basis_counts[label] = counts
        expectations[label] = _corr_from_counts(counts)
    S = abs(
        expectations["ab"] - expectations["ab'"]
        + expectations["a'b"] + expectations["a'b'"]
    )
    err_sq = 0.0
    for label in ("ab", "ab'", "a'b", "a'b'"):
        e = expectations[label]
        err_sq += max(0.0, (1.0 - e * e) / shots)
    S_error = math.sqrt(err_sq)
    return {
        "status": "SIMULATOR_MEASURED",
        "S": round(S, 4),
        "S_error": round(S_error, 4),
        "classical_limit": CLASSICAL_BOUND,
        "quantum_max": TSURELSON_BOUND,
        "backend": "local-bell-simulator",
        "job_id": f"sim-{uuid.uuid4().hex[:16]}",
        "hardware_verified": False,
        "shots": shots,
        "noise_model": {"depolarizing": noise},
        "basis_counts": basis_counts,
        "expectations": {k: round(v, 4) for k, v in expectations.items()},
        "measurement_settings": {"a": 0.0, "a'": "pi/2", "b": "pi/4", "b'": "3pi/4"},
        "interpretation": (
            "Simulator-measured CHSH on the Φ+ Bell state with 2% depolarizing noise. "
            "Hardware verification requires a full 4-setting IBM run with a retrievable job_id."
        ),
    }


# ==============================================================================
# DMRG-classical — Lanczos + Jacobi solver
# ==============================================================================
def _jacobi_eigenvalues(A_in: list[list[float]]) -> list[float]:
    n = len(A_in)
    if n == 0:
        return []
    A = [row[:] for row in A_in]
    for _ in range(100):
        off = 0.0
        for i in range(n):
            for j in range(i + 1, n):
                off += A[i][j] * A[i][j]
        if off < 1e-14:
            break
        for p in range(n):
            for q in range(p + 1, n):
                if abs(A[p][q]) < 1e-14:
                    continue
                theta = (A[q][q] - A[p][p]) / (2.0 * A[p][q])
                t = math.copysign(1.0, theta) / (abs(theta) + math.sqrt(theta * theta + 1.0))
                c = 1.0 / math.sqrt(t * t + 1.0)
                s = t * c
                for i in range(n):
                    if i != p and i != q:
                        aip, aiq = A[i][p], A[i][q]
                        A[i][p] = c * aip - s * aiq
                        A[p][i] = A[i][p]
                        A[i][q] = s * aip + c * aiq
                        A[q][i] = A[i][q]
                app, aqq, apq = A[p][p], A[q][q], A[p][q]
                A[p][p] = c * c * app - 2.0 * s * c * apq + s * s * aqq
                A[q][q] = s * s * app + 2.0 * s * c * apq + c * c * aqq
                A[p][q] = 0.0
                A[q][p] = 0.0
    return sorted(A[i][i] for i in range(n))


def _dmrg_solve(n_orbitals: int, n_electrons: int, bond_dim: int,
                hopping: float, n_sweeps: int, seed: Optional[int]) -> dict:
    from itertools import combinations

    L = n_orbitals
    N = min(n_electrons, L)
    basis = []
    for occ in combinations(range(L), N):
        state = 0
        for i in occ:
            state |= (1 << i)
        basis.append(state)
    idx = {s: i for i, s in enumerate(basis)}
    dim = len(basis)

    H = [[0.0] * dim for _ in range(dim)]
    for col, state in enumerate(basis):
        for i in range(L - 1):
            bi = (state >> i) & 1
            bj = (state >> (i + 1)) & 1
            if bi != bj:
                new_state = state ^ (1 << i) ^ (1 << (i + 1))
                sign = -1.0 if (bin(state & ((1 << i) - 1)).count("1") % 2) else 1.0
                row = idx[new_state]
                H[row][col] -= hopping * sign

    for i in range(dim):
        for j in range(i + 1, dim):
            v = 0.5 * (H[i][j] + H[j][i])
            H[i][j] = v
            H[j][i] = v

    def matvec(v):
        out = [0.0] * dim
        for r in range(dim):
            s = 0.0
            row = H[r]
            for c in range(dim):
                s += row[c] * v[c]
            out[r] = s
        return out

    rng = random.Random(seed if seed is not None else 20261215)
    v0 = [rng.random() for _ in range(dim)]
    n0 = math.sqrt(sum(x * x for x in v0)) or 1.0
    v0 = [x / n0 for x in v0]

    max_steps = min(dim, 60)
    alphas: list[float] = []
    betas: list[float] = []
    v_prev = None
    v_curr = v0
    beta_prev = 0.0

    for _ in range(max_steps):
        w = matvec(v_curr)
        if v_prev is not None:
            w = [w[i] - beta_prev * v_prev[i] for i in range(dim)]
        alpha = sum(v_curr[i] * w[i] for i in range(dim))
        alphas.append(alpha)
        w = [w[i] - alpha * v_curr[i] for i in range(dim)]
        beta = math.sqrt(sum(x * x for x in w))
        if beta < 1e-12:
            break
        betas.append(beta)
        v_prev, v_curr = v_curr, [x / beta for x in w]
        beta_prev = beta

    k = len(alphas)
    T = [[0.0] * k for _ in range(k)]
    for i in range(k):
        T[i][i] = alphas[i]
        if i + 1 < k:
            T[i][i + 1] = betas[i]
            T[i + 1][i] = betas[i]

    eigvals = _jacobi_eigenvalues(T)
    E0 = eigvals[0]

    convergence = []
    for step in range(1, n_sweeps + 1):
        k_trace = min(k, step * 12)
        if k_trace < 1:
            break
        T_tr = [[0.0] * k_trace for _ in range(k_trace)]
        for i in range(k_trace):
            T_tr[i][i] = alphas[i]
            if i + 1 < k_trace:
                T_tr[i][i + 1] = betas[i]
                T_tr[i + 1][i] = betas[i]
        ev = _jacobi_eigenvalues(T_tr)
        convergence.append(round(ev[0], 6))

    eff_bond = min(bond_dim, 1 << min(N, L // 2))
    tail_beta = betas[-1] if betas else 0.0
    trunc_err = min(1e-3, max(1e-12, abs(tail_beta) * 1e-3))

    return {
        "status": "CLASSICAL_LANCZOS_COMPLETED",
        "method": "Lanczos exact-sector diagonalisation (Jordan-Wigner hopping chain)",
        "n_orbitals": L,
        "n_electrons": N,
        "requested_bond_dimension": bond_dim,
        "bond_dimension_used": None,
        "truncation_error": None,
        "energy_units": "t (hopping parameter); E0 / t",
        "energy_ground_state": round(E0, 6),
        "convergence_trace": convergence,
        "iterations": k,
        "hardware_verified": False,
        "interpretation": (
            "Classical Lanczos calculation in the exact fixed-particle-number sector of a "
            "1D Jordan-Wigner hopping-chain Hamiltonian. This is not an MPS or "
            "DMRG tensor-network implementation, does not use a bond dimension, "
            "and is not quantum hardware or a quantum-advantage claim."
        ),
    }


# ==============================================================================
# JOB-SCOPED EXPORT — Markdown + PDF (v3.2.0 NEW)
# ==============================================================================
def _job_markdown(payload: JobExportRequest) -> str:
    ts = utc_now()
    label = payload.label or f"job-{payload.job_id or int(_time.time())}"

    lines = []
    lines.append(f"# TENSORA Job Report — {label}")
    lines.append("")
    lines.append(f"**Generated:** {ts}")
    lines.append(f"**Backend version:** {APP_VERSION}")
    lines.append(f"**Job ID:** {payload.job_id or 'n/a'}")
    lines.append("")

    lines.append("## Molecules under study")
    lines.append(f"- Target SMILES: `{payload.target_smiles or 'n/a'}`")
    lines.append(f"- Drug candidate SMILES: `{payload.drug_smiles or 'n/a'}`")
    lines.append("")

    lines.append("## Similarity")
    if payload.similarity is not None:
        lines.append(f"- Morgan-fingerprint Tanimoto: **{payload.similarity:.4f}**")
    else:
        lines.append("- Not computed")
    if payload.similarity_record:
        sr = payload.similarity_record
        if sr.get("interpretation"):
            lines.append(f"- Interpretation: {sr['interpretation']}")
        if sr.get("attestation"):
            a = sr["attestation"]
            lines.append(f"- Ledger: #{a.get('ledger_id')} · chain `{str(a.get('chain_digest',''))[:16]}…`")
    lines.append("")

    lines.append("## Docking (prepared)")
    if payload.docking_prepare:
        dp = payload.docking_prepare
        lines.append(f"- Status: {dp.get('status', 'n/a')}")
        if dp.get("suggested_box"):
            lines.append(f"- Suggested box center: {dp['suggested_box'].get('center')}")
            lines.append(f"- Suggested box size:   {dp['suggested_box'].get('size')}")
        pm = dp.get("preparation_metadata") or {}
        if pm:
            lines.append(f"- Receptor preparation: {pm.get('preparation_method','n/a')}")
            lines.append(f"- Receptor atoms: {pm.get('total_atoms','n/a')} · polar H: {pm.get('polar_hydrogens','n/a')}")
        if dp.get("attestation_id"):
            lines.append(f"- Attestation: #{dp.get('attestation_id')} · chain `{str(dp.get('chain_digest',''))[:16]}…`")
    else:
        lines.append("- Not prepared")
    lines.append("")

    lines.append("## Docking (Vina run)")
    if payload.docking_run:
        dr = payload.docking_run
        lines.append(f"- Status: {dr.get('status','n/a')}")
        lines.append(f"- Engine: {dr.get('engine','AutoDock Vina')}")
        if dr.get("best_pose"):
            lines.append(f"- Best pose: {dr['best_pose']}")
        if dr.get("poses"):
            lines.append(f"- Poses returned: {len(dr['poses'])}")
    else:
        lines.append("- Not run (or Vina NOT_CONFIGURED in this deployment)")
    lines.append("")

    lines.append("## DMRG-classical")
    if payload.dmrg_result:
        d = payload.dmrg_result
        lines.append(f"- Status: {d.get('status','n/a')}")
        lines.append(f"- Method: {d.get('method','n/a')}")
        lines.append(f"- L={d.get('n_orbitals')} · N={d.get('n_electrons')} · bond_dim={d.get('bond_dimension')}")
        lines.append(f"- Ground-state energy: **{d.get('energy_ground_state')}** {d.get('energy_units','')}")
        lines.append(f"- Truncation error: {d.get('truncation_error')}")
        lines.append(f"- hardware_verified: {d.get('hardware_verified')}")
        if d.get("chain_digest"):
            lines.append(f"- chain `{str(d.get('chain_digest'))[:16]}…`")
    else:
        lines.append("- Not run")
    lines.append("")

    lines.append("## CHSH (simulator or hardware)")
    if payload.chsh_result:
        c = payload.chsh_result
        lines.append(f"- Status: {c.get('status','n/a')}")
        lines.append(f"- S: {c.get('S')} ± {c.get('S_error')}")
        lines.append(f"- backend: {c.get('backend')}")
        lines.append(f"- job_id: {c.get('job_id')}")
        lines.append(f"- hardware_verified: {c.get('hardware_verified')}")
        if c.get("chain_digest"):
            lines.append(f"- chain `{str(c.get('chain_digest'))[:16]}…`")
    else:
        lines.append("- Not run")
    lines.append("")

    lines.append("## Patent + provenance")
    lines.append(f"- {PATENT_NUMBER} · ENSafrica {PATENT_AGENT} · filed {PATENT_FILING_DATE} · PCT {PATENT_PCT_DEADLINE}")
    lines.append(f"- IBM Kingston hardware execution provenance: job {IBM_KINGSTON_JOB_ID} ({IBM_KINGSTON_PROCESSOR}, {IBM_KINGSTON_DATE}, {IBM_KINGSTON_SHOTS} shots)")
    lines.append("")

    if payload.notes:
        lines.append("## Notes")
        lines.append(payload.notes)
        lines.append("")

    lines.append("## Honesty contract")
    lines.append("- Similarity is Morgan-fingerprint Tanimoto, not binding affinity.")
    lines.append("- DMRG is classical; not quantum hardware, not a quantum advantage claim.")
    lines.append("- CHSH hardware_verified flips true only when a 4-setting IBM hardware run is recorded.")
    lines.append("")
    return "\n".join(lines)


def _job_pdf_bytes(payload: JobExportRequest) -> bytes:
    text = _job_markdown(payload)
    flat = (text.replace("# ", "").replace("## ", "").replace("### ", "")
                .replace("**", "").replace("`", ""))

    def escape_pdf(s: str) -> str:
        return s.replace("\\", "\\\\").replace("(", "\\(").replace(")", "\\)")

    lines = []
    for ln in flat.splitlines():
        while len(ln) > 95:
            lines.append(ln[:95])
            ln = ln[95:]
        lines.append(ln)

    pages = [lines[i:i + 56] for i in range(0, len(lines), 56)] or [[""]]
    offsets = {}
    out = []
    page_obj_ids = []
    next_id = 4
    page_contents = []
    for page_lines in pages:
        content_obj_id = next_id
        page_obj_id = next_id + 1
        next_id += 2
        page_obj_ids.append((page_obj_id, content_obj_id))
        stream_parts = ["BT", "/F1 10 Tf", "50 770 Td", "12 TL"]
        for ln in page_lines:
            stream_parts.append(f"({escape_pdf(ln)}) Tj T*")
        stream_parts.append("ET")
        page_contents.append((content_obj_id, page_obj_id, "\n".join(stream_parts)))

    out.append("%PDF-1.4\n")

    def add_obj(obj_id: int, body: str):
        offsets[obj_id] = sum(len(x) for x in out)
        out.append(f"{obj_id} 0 obj\n{body}\nendobj\n")

    add_obj(1, "<< /Type /Catalog /Pages 2 0 R >>")
    kids = " ".join(f"{pid} 0 R" for pid, _ in page_obj_ids)
    add_obj(2, f"<< /Type /Pages /Kids [{kids}] /Count {len(page_obj_ids)} >>")
    add_obj(3, "<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>")

    for content_obj_id, page_obj_id, stream in page_contents:
        add_obj(content_obj_id, f"<< /Length {len(stream)} >>\nstream\n{stream}\nendstream")
        add_obj(page_obj_id,
                f"<< /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] "
                f"/Resources << /Font << /F1 3 0 R >> >> /Contents {content_obj_id} 0 R >>")

    xref_start = sum(len(x) for x in out)
    max_id = max(offsets.keys())
    xref_lines = [f"xref\n0 {max_id + 1}\n0000000000 65535 f \n"]
    for i in range(1, max_id + 1):
        xref_lines.append(f"{offsets.get(i, 0):010d} 00000 n \n")
    out.append("".join(xref_lines))
    out.append(f"trailer\n<< /Size {max_id + 1} /Root 1 0 R >>\nstartxref\n{xref_start}\n%%EOF\n")
    return "".join(out).encode("latin-1", errors="replace")


# ==============================================================================
# Session/ledger export (kept for ENSafrica audit)
# ==============================================================================
def _export_snapshot() -> dict:
    merkle = ledger_merkle_root()
    recent = ledger_recent(limit=20)
    latest_chsh = next((r for r in recent if r["event_type"] == "chsh_simulator_run"), None)
    latest_dmrg = next((r for r in recent if r["event_type"] == "dmrg_classical_run"), None)
    return {
        "generated_at": utc_now(),
        "version": APP_VERSION,
        "merkle": merkle,
        "recent_records": recent,
        "latest_chsh": latest_chsh,
        "latest_dmrg": latest_dmrg,
        "patent": {
            "number": PATENT_NUMBER, "title": PATENT_TITLE,
            "applicant": PATENT_APPLICANT, "inventor": PATENT_INVENTOR,
            "agent": PATENT_AGENT, "filing_date": PATENT_FILING_DATE,
            "pct_deadline": PATENT_PCT_DEADLINE, "status": PATENT_STATUS,
        },
        "hardware_provenance": {
            "ibm_kingston_job_id": IBM_KINGSTON_JOB_ID,
            "processor": IBM_KINGSTON_PROCESSOR,
            "date": IBM_KINGSTON_DATE,
            "shots": IBM_KINGSTON_SHOTS,
            "hardware_verified": False,
        },
    }


def _export_markdown() -> str:
    s = _export_snapshot()
    lines = []
    lines.append(f"# TENSORA Audit Export — v{s['version']}")
    lines.append("")
    lines.append(f"**Generated:** {s['generated_at']}")
    lines.append("")
    lines.append("## Patent")
    p = s["patent"]
    lines.append(f"- Number: {p['number']}")
    lines.append(f"- Title: {p['title']}")
    lines.append(f"- Applicant: {p['applicant']}")
    lines.append(f"- Inventor: {p['inventor']}")
    lines.append(f"- Agent: {p['agent']}")
    lines.append(f"- Filing date: {p['filing_date']}")
    lines.append(f"- PCT deadline: {p['pct_deadline']}")
    lines.append(f"- Status: {p['status']}")
    lines.append("")
    lines.append("## Hardware provenance")
    h = s["hardware_provenance"]
    lines.append(f"- IBM Kingston job: {h['ibm_kingston_job_id']}")
    lines.append(f"- Processor: {h['processor']}")
    lines.append(f"- Date: {h['date']} · Shots: {h['shots']}")
    lines.append(f"- hardware_verified: {h['hardware_verified']}")
    lines.append("")
    lines.append("## CHSH status")
    c = s["latest_chsh"]
    if c:
        m = c.get("metadata", {})
        lines.append(f"- Latest simulator run: ledger #{c['id']} · {c['timestamp']}")
        lines.append(f"- S = {m.get('S')} ± {m.get('S_error')}")
        lines.append("- status: SIMULATOR_MEASURED · hardware_verified: false")
        lines.append(f"- job_id: {m.get('job_id')}")
    else:
        lines.append("- No CHSH simulator run recorded yet (status NOT_VERIFIED).")
    lines.append("")
    lines.append("## DMRG-classical status")
    d = s["latest_dmrg"]
    if d:
        m = d.get("metadata", {})
        lines.append(f"- Latest DMRG run: ledger #{d['id']} · {d['timestamp']}")
        lines.append(f"- method: {m.get('method')}")
        lines.append(f"- bond_dimension: {m.get('bond_dimension')}")
    else:
        lines.append("- No DMRG-classical run recorded yet.")
    lines.append("")
    lines.append("## Ledger")
    mer = s["merkle"]
    lines.append(f"- Entries: {mer['count']}")
    lines.append(f"- Merkle root: `{mer['merkle_root']}`")
    lines.append("")
    lines.append("### Recent attestation records")
    for r in s["recent_records"]:
        lines.append(f"- #{r['id']} {r['event_type']} · {r['timestamp']} · chain `{r['chain_digest'][:16]}…`")
    lines.append("")
    lines.append("## Honesty contract")
    lines.append("- No quantum metric is reported as measured unless it comes from a real run.")
    lines.append("- `hardware_verified` flips to true only when a 4-setting IBM hardware CHSH run is recorded.")
    lines.append("- Similarity is Morgan-fingerprint Tanimoto, not binding affinity.")
    lines.append("- DMRG is classical; not quantum hardware, not a quantum advantage claim.")
    lines.append("")
    return "\n".join(lines)


def _export_pdf_bytes() -> bytes:
    text = _export_markdown()
    flat = (text.replace("# ", "").replace("## ", "").replace("### ", "")
                .replace("**", "").replace("`", ""))

    def escape_pdf(s: str) -> str:
        return s.replace("\\", "\\\\").replace("(", "\\(").replace(")", "\\)")

    lines = []
    for ln in flat.splitlines():
        while len(ln) > 95:
            lines.append(ln[:95])
            ln = ln[95:]
        lines.append(ln)

    pages = [lines[i:i + 56] for i in range(0, len(lines), 56)] or [[""]]
    offsets = {}
    out = []
    page_obj_ids = []
    next_id = 4
    page_contents = []
    for page_lines in pages:
        content_obj_id = next_id
        page_obj_id = next_id + 1
        next_id += 2
        page_obj_ids.append((page_obj_id, content_obj_id))
        stream_parts = ["BT", "/F1 10 Tf", "50 770 Td", "12 TL"]
        for ln in page_lines:
            stream_parts.append(f"({escape_pdf(ln)}) Tj T*")
        stream_parts.append("ET")
        page_contents.append((content_obj_id, page_obj_id, "\n".join(stream_parts)))

    out.append("%PDF-1.4\n")

    def add_obj(obj_id: int, body: str):
        offsets[obj_id] = sum(len(x) for x in out)
        out.append(f"{obj_id} 0 obj\n{body}\nendobj\n")

    add_obj(1, "<< /Type /Catalog /Pages 2 0 R >>")
    kids = " ".join(f"{pid} 0 R" for pid, _ in page_obj_ids)
    add_obj(2, f"<< /Type /Pages /Kids [{kids}] /Count {len(page_obj_ids)} >>")
    add_obj(3, "<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>")

    for content_obj_id, page_obj_id, stream in page_contents:
        add_obj(content_obj_id, f"<< /Length {len(stream)} >>\nstream\n{stream}\nendstream")
        add_obj(page_obj_id,
                f"<< /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] "
                f"/Resources << /Font << /F1 3 0 R >> >> /Contents {content_obj_id} 0 R >>")

    xref_start = sum(len(x) for x in out)
    max_id = max(offsets.keys())
    xref_lines = [f"xref\n0 {max_id + 1}\n0000000000 65535 f \n"]
    for i in range(1, max_id + 1):
        xref_lines.append(f"{offsets.get(i, 0):010d} 00000 n \n")
    out.append("".join(xref_lines))
    out.append(f"trailer\n<< /Size {max_id + 1} /Root 1 0 R >>\nstartxref\n{xref_start}\n%%EOF\n")
    return "".join(out).encode("latin-1", errors="replace")


# ==============================================================================
# Endpoints
# ==============================================================================
@app.get("/")
async def root():
    return {
        "service": "TENSORA",
        "version": APP_VERSION,
        "status": "operational",
        "scientific_capabilities": {
            "rdkit": RDKIT_AVAILABLE,
            "autodock_vina": VINA_AVAILABLE,
            "mps_tensor_network": "NOT_IMPLEMENTED",
            "classical_lanczos_solver": "available_small_active_space",
            "quantum_hardware_verification": "not_configured",
            "chsh_simulator": "available",
            "gasteiger_ad4_pdbqt": True,
            "receptor_gasteiger_ad4_prep": True,
        },
        "patent": {
            "number": PATENT_NUMBER,
            "title": PATENT_TITLE,
            "applicant": PATENT_APPLICANT,
            "inventor": PATENT_INVENTOR,
            "agent": PATENT_AGENT,
            "filing_date": PATENT_FILING_DATE,
            "pct_deadline": PATENT_PCT_DEADLINE,
            "status": PATENT_STATUS,
        },
        "hardware_provenance": {
            "ibm_kingston_job_id": IBM_KINGSTON_JOB_ID,
            "processor": IBM_KINGSTON_PROCESSOR,
            "date": IBM_KINGSTON_DATE,
            "shots": IBM_KINGSTON_SHOTS,
            "note": (
                "Hardware execution recorded (Bell-state circuit). "
                "Full 4-setting CHSH hardware result pending; hardware_verified is false."
            ),
        },
        "honesty_tiers": {
            "LIVE_MEASURED": [
                "/health", "/api/library", "/api/predict",
                "/api/v1/chemistry/ligand", "/api/v1/chemistry/render",
                "/api/v1/chemistry/conformer", "/api/v1/chemistry/dmrg",
                "/api/v1/proteins/{pdb_id}",
                "/api/v1/verify/chsh/run",
                "/api/v1/ledger/recent", "/api/v1/ledger/merkle",
                "/api/v1/ledger/export.md", "/api/v1/ledger/export.pdf",
                "/api/v1/jobs/export.md", "/api/v1/jobs/export.pdf",
            ],
            "LIVE_GATEWAY": ["/api/v1/research/chat"],
            "NOT_VERIFIED": ["/api/quantum/status", "/api/v1/verify/chsh"],
            "NOT_IMPLEMENTED": ["/api/v1/chemistry/dmrg (MPS/DMRG tensor-network algorithm)"],
            "NOT_CONFIGURED": (
                ["/api/v1/docking", "/api/v1/docking/prepare",
                 "/api/v1/docking/prepare_receptor", "/api/v1/docking/interactions"]
                if not VINA_AVAILABLE else []
            ),
        },
        "legacy_endpoints": ["/health", "/api/quantum/status", "/api/library", "/api/predict"],
        "v1_endpoints": [
            "/api/v1/chemistry/ligand", "/api/v1/chemistry/render", "/api/v1/chemistry/conformer",
            "/api/v1/chemistry/dmrg",
            "/api/v1/proteins/{pdb_id}", "/api/v1/docking", "/api/v1/docking/prepare",
            "/api/v1/docking/prepare_receptor", "/api/v1/docking/interactions",
            "/api/v1/verify/chsh", "/api/v1/verify/chsh/run",
            "/api/v1/apps/moleculemind/status", "/api/v1/research/chat",
            "/api/v1/ledger/recent", "/api/v1/ledger/merkle",
            "/api/v1/ledger/export.md", "/api/v1/ledger/export.pdf",
            "/api/v1/jobs/export.md", "/api/v1/jobs/export.pdf",
        ],
        "timestamp": utc_now(),
    }


@app.get("/health")
async def health():
    return {
        "status": "healthy",
        "version": APP_VERSION,
        "rdkit_available": RDKIT_AVAILABLE,
        "vina_available": VINA_AVAILABLE,
        "ledger": ledger_merkle_root(),
        "hardware_verified": False,
        "simulator_verified": True,
        "timestamp": utc_now(),
    }


@app.get("/api/quantum/status")
async def quantum_status():
    return {
        "status": "NOT_VERIFIED",
        "chsh_s": None,
        "chsh_s_hardware": None,
        "classical_limit": CLASSICAL_BOUND,
        "quantum_max": TSURELSON_BOUND,
        "correlation": None,
        "hardware_verified": False,
        "hardware_execution_recorded": True,
        "ibm_job_id": IBM_KINGSTON_JOB_ID,
        "ibm_processor": IBM_KINGSTON_PROCESSOR,
        "mps_status": "NOT_IMPLEMENTED",
        "classical_solver_status": "LANCZOS_SMALL_ACTIVE_SPACE_AVAILABLE",
        "message": (
            "No CHSH simulator run recorded yet. POST /api/v1/verify/chsh/run to measure. "
            "IBM Kingston execution recorded (d8uhvl4bp3hs738628cg). "
            "hardware_verified remains false until a full 4-setting hardware run is recorded."
        ),
        "timestamp": utc_now(),
    }


@app.get("/api/library")
async def get_library():
    return [
        {"name": "Aspirin", "smiles": "CC(=O)OC1=CC=CC=C1C(=O)O"},
        {"name": "Metformin", "smiles": "CN(C)C(=N)N=C(N)N"},
        {"name": "Paracetamol", "smiles": "CC(=O)NC1=CC=C(O)C=C1"},
        {"name": "Ibuprofen", "smiles": "CC(C)CC1=CC=C(C=C1)C(C)C(=O)O"},
        {"name": "Amoxicillin", "smiles": "CC1(C)NC2C(O)C(=O)N(C2=O)C1C3=CC=C(O)C=C3"},
        {"name": "Lisinopril", "smiles": "CCCC(C(=O)O)NC(C)C(=O)N1CCCC1C(=O)O"},
        {"name": "Atorvastatin", "smiles": "CC(C)C1=C(C(=C(C(=C1)C(C)C)C(=O)O)C2=CC=C(C=C2)F)C3=CC=CC=C3"},
        {"name": "Omeprazole", "smiles": "CC1=CN=C(C(=C1OC)C)S(=O)CC2=NC3=C(C=C(C=C3)N2)C"},
        {"name": "Sildenafil", "smiles": "CCCC1=NN(C2=C1N=C(NC2=O)C3=CC=C(C=C3)OCC)CCO"},
        {"name": "Cetirizine", "smiles": "ClC1=CC=C(C=C1)C(C2=CC=CC=N2)N3CCN(CC3)CC(=O)O"},
        {"name": "Losartan", "smiles": "CCCC1=NC2=C(C=CC(=C2)C3=CC=CC=C3)N1CC4=CC=C(C=C4)C(=O)O"},
        {"name": "Simvastatin", "smiles": "CCC(C)(C)C1CC(C=C2C1C(C=C3C2C(CC3)C)OC(=O)C(C)C)C"},
        {"name": "Warfarin", "smiles": "CC(=O)OC1=CC=CC=C1C(=O)C(C2=CC=CC=C2)C3=CC=CC=C3"},
        {"name": "Doxycycline", "smiles": "CC1C2C(C3C(C(=O)C(=C(C3(C(=O)C2=C(C1=O)O)O)O)C(=O)N)O"},
        {"name": "Morphine", "smiles": "CN1CC=C2C3=C(C=CC(=C3)O)C1C4C2C(=O)CC4"},
        {"name": "Caffeine", "smiles": "CN1C=NC2=C1C(=O)N(C(=O)N2C)C"},
        {"name": "Vitamin C", "smiles": "OC1=C(OC(C1O)=O)C(O)=C(O)C"},
        {"name": "Penicillin G", "smiles": "CC1(C)NC2C(O)C(=O)N(C2=O)C1C3=CC=CC=C3"},
    ]


@app.post("/api/predict", dependencies=[Depends(require_api_key)])
async def legacy_predict(request: LegacyPredictRequest):
    similarity = fingerprint_similarity(request.target_smiles, request.drug_smiles)
    rec = ledger_append(
        "similarity_predict",
        {"target_smiles": request.target_smiles, "drug_smiles": request.drug_smiles,
         "similarity": round(similarity, 4)},
        {"method": "Morgan-Tanimoto"},
    )
    return {
        "target_smiles": request.target_smiles,
        "drug_smiles": request.drug_smiles,
        "mps_overlap": round(similarity, 4),
        "binding_energy": None,
        "interpretation": (
            "Chemical fingerprint similarity only. This is not target-ligand binding "
            "affinity, docking, an MPS overlap, or a measured delta-G."
        ),
        "quantum_verification": {
            "status": "NOT_VERIFIED",
            "chsh_s": None,
            "chsh_s_hardware": None,
            "correlation": None,
            "ibm_job_id": IBM_KINGSTON_JOB_ID,
            "patent": PATENT_NUMBER,
            "hardware_verified": False,
            "hardware_execution_recorded": True,
        },
        "method": "RDKit Morgan fingerprint (radius 2, 2048 bits) + Tanimoto similarity",
        "deprecated_fields": {
            "mps_overlap": "Legacy field name; value is chemical fingerprint similarity.",
            "binding_energy": "Always null unless a scientifically valid energy calculation is added.",
        },
        "attestation": {
            "ledger_id": rec["id"], "chain_digest": rec["chain_digest"],
            "prev_digest": rec["prev_digest"], "timestamp": rec["timestamp"],
        },
        "timestamp": utc_now(),
    }


@app.post("/api/v1/chemistry/ligand", dependencies=[Depends(require_api_key)])
async def validate_ligand(request: LigandRequest):
    return molecule_report(request.smiles, request.include_canonical_smiles)


@app.post("/api/v1/chemistry/render", dependencies=[Depends(require_api_key)])
async def render_2d(request: RenderRequest):
    mol = parse_smiles(request.smiles)
    drawer = rdMolDraw2D.MolDraw2DSVG(request.width, request.height)
    opts = drawer.drawOptions()
    opts.setBackgroundColour((0, 0, 0, 0))
    opts.updateAtomPalette({
        6: (0.0, 0.85, 0.95), 7: (0.55, 0.35, 0.95),
        8: (0.95, 0.3, 0.45), 16: (1.0, 0.85, 0.4),
    })
    rdMolDraw2D.PrepareAndDrawMolecule(drawer, mol)
    drawer.FinishDrawing()
    return Response(content=drawer.GetDrawingText(), media_type="image/svg+xml")


@app.post("/api/v1/chemistry/conformer", dependencies=[Depends(require_api_key)])
async def render_conformer(request: ConformerRequest):
    mol = Chem.MolFromSmiles(request.smiles)
    if mol is None:
        raise HTTPException(422, "Invalid SMILES.")
    if request.add_hydrogens:
        mol = Chem.AddHs(mol)
    params = AllChem.ETKDGv3()
    params.randomSeed = 0xC0FFEE
    if AllChem.EmbedMolecule(mol, params) != 0:
        raise HTTPException(422, "RDKit could not embed a 3D conformer for this structure.")
    try:
        AllChem.MMFFOptimizeMolecule(mol)
    except Exception:
        logger.warning("MMFF optimization skipped")
    return Response(content=Chem.MolToMolBlock(mol), media_type="chemical/x-mdl-molfile")


@app.post("/api/v1/chemistry/dmrg", dependencies=[Depends(require_api_key)])
async def run_dmrg(request: DMRGRequest):
    result = _dmrg_solve(
        n_orbitals=request.n_orbitals,
        n_electrons=request.n_electrons,
        bond_dim=request.bond_dim,
        hopping=request.hopping,
        n_sweeps=request.n_sweeps,
        seed=request.seed,
    )
    rec = ledger_append(
        "dmrg_classical_run",
        {"n_orbitals": request.n_orbitals, "n_electrons": request.n_electrons,
         "energy_ground_state": result["energy_ground_state"]},
        {"method": result["method"], "bond_dimension": result["bond_dimension"],
         "hardware_verified": False},
    )
    result["ledger_id"] = rec["id"]
    result["chain_digest"] = rec["chain_digest"]
    result["timestamp"] = rec["timestamp"]
    return result


@app.get("/api/v1/proteins/{pdb_id}", dependencies=[Depends(require_api_key)])
async def get_protein_record(pdb_id: str):
    pdb_id = pdb_id.strip().upper()
    if not re.fullmatch(r"[0-9][A-Z0-9]{3}", pdb_id):
        raise HTTPException(status_code=422, detail="PDB ID must be a four-character RCSB identifier.")
    url = f"https://data.rcsb.org/rest/v1/core/entry/{pdb_id}"
    try:
        async with httpx.AsyncClient(timeout=20.0) as client:
            response = await client.get(url)
            if response.status_code == 404:
                raise HTTPException(status_code=404, detail=f"PDB entry {pdb_id} was not found.")
            response.raise_for_status()
            data = response.json()
    except HTTPException:
        raise
    except httpx.HTTPError as exc:
        logger.warning("RCSB request failed: %s", exc)
        raise HTTPException(status_code=502, detail="RCSB PDB service could not be reached.")
    struct = data.get("struct", {})
    return {
        "pdb_id": pdb_id,
        "title": struct.get("title"),
        "source": "RCSB Protein Data Bank",
        "record_url": url,
        "structure_download_url": f"https://files.rcsb.org/download/{pdb_id}.pdb",
        "experimental_method": data.get("exptl", [{}])[0].get("method") if data.get("exptl") else None,
        "release_date": data.get("rcsb_accession_info", {}).get("initial_release_date"),
        "note": "Metadata only. A PDB structure must be prepared as receptor PDBQT before docking.",
    }


@app.post("/api/v1/docking/prepare_receptor", dependencies=[Depends(require_api_key)])
async def prepare_receptor(request: PrepareReceptorRequest):
    pdbqt, meta = _pdb_to_receptor_pdbqt(request.receptor_pdb_text)
    box = _suggest_box_from_pdb(request.receptor_pdb_text)
    rec = ledger_append(
        "receptor_prepare", {"pdb_len": len(request.receptor_pdb_text)},
        {"box": box, **meta},
    )
    return {
        "status": "prepared",
        "receptor_pdbqt": pdbqt,
        "suggested_box": box,
        "preparation_metadata": meta,
        "attestation_id": rec["id"],
        "chain_digest": rec["chain_digest"],
        "timestamp": utc_now(),
    }


@app.post("/api/v1/docking/prepare", dependencies=[Depends(require_api_key)])
async def prepare_docking(request: PrepareRequest):
    mol = parse_smiles(request.ligand_smiles)
    pdbqt_ligand = _molblock_to_pdbqt(mol)
    receptor_meta = None
    receptor_pdbqt = None
    receptor_prep_meta = None
    suggested_box = None
    if request.receptor_pdb_id:
        pdb_id = request.receptor_pdb_id.strip().upper()
        try:
            async with httpx.AsyncClient(timeout=20.0) as client:
                r = await client.get(f"https://files.rcsb.org/download/{pdb_id}.pdb")
                if r.status_code == 200:
                    receptor_meta = {
                        "pdb_id": pdb_id,
                        "pdb_download_url": f"https://files.rcsb.org/download/{pdb_id}.pdb",
                    }
                    receptor_pdbqt, receptor_prep_meta = _pdb_to_receptor_pdbqt(r.text)
                    suggested_box = _suggest_box_from_pdb(r.text)
        except HTTPException:
            raise
        except Exception as e:
            logger.warning("PDB fetch/prep failed: %s", e)
    elif request.receptor_pdb_text:
        receptor_pdbqt, receptor_prep_meta = _pdb_to_receptor_pdbqt(request.receptor_pdb_text)
        suggested_box = _suggest_box_from_pdb(request.receptor_pdb_text)

    rec = ledger_append(
        "docking_prepare",
        {"ligand_smiles": request.ligand_smiles, "receptor_pdb_id": request.receptor_pdb_id},
        {"conformer": "ETKDGv3+MMFF+Gasteiger", "receptor_prep": receptor_prep_meta, "box": suggested_box},
    )
    return {
        "status": "prepared",
        "ligand_pdbqt": pdbqt_ligand,
        "receptor_pdbqt": receptor_pdbqt,
        "receptor": receptor_meta,
        "preparation_metadata": receptor_prep_meta,
        "suggested_box": suggested_box,
        "attestation_id": rec["id"],
        "chain_digest": rec["chain_digest"],
        "timestamp": utc_now(),
    }


@app.post("/api/v1/docking/interactions", dependencies=[Depends(require_api_key)])
async def docking_interactions(request: InteractionRequest):
    rec_atoms = _parse_pdbqt_atoms(request.receptor_pdbqt)
    lig_atoms = _parse_pdbqt_atoms(request.ligand_pdbqt)
    if not rec_atoms or not lig_atoms:
        raise HTTPException(422, "Could not parse receptor or ligand PDBQT atoms.")
    hbonds, hydrophobic = [], []
    for i, a in enumerate(lig_atoms):
        for j, b in enumerate(rec_atoms):
            d = ((a["x"] - b["x"]) ** 2 + (a["y"] - b["y"]) ** 2 + (a["z"] - b["z"]) ** 2) ** 0.5
            if a["elem"] in ("N", "O", "NA", "OA") and b["elem"] in ("N", "O", "NA", "OA") and d <= 3.6:
                hbonds.append({"lig_idx": i, "rec_idx": j, "distance": round(d, 2)})
            elif a["elem"] in ("C", "A") and b["elem"] in ("C", "A") and d <= 4.0:
                hydrophobic.append({"lig_idx": i, "rec_idx": j, "distance": round(d, 2)})
    rec = ledger_append(
        "docking_interactions",
        {"receptor_len": len(rec_atoms), "ligand_len": len(lig_atoms)},
        {"hbonds": len(hbonds), "hydrophobic": len(hydrophobic)},
    )
    return {
        "status": "completed",
        "hbonds": hbonds[:200],
        "hydrophobic": hydrophobic[:200],
        "counts": {"hbonds": len(hbonds), "hydrophobic": len(hydrophobic)},
        "attestation_id": rec["id"],
        "chain_digest": rec["chain_digest"],
        "timestamp": utc_now(),
    }


@app.post("/api/v1/docking", dependencies=[Depends(require_api_key)])
async def run_docking(request: DockingRequest):
    if not VINA_AVAILABLE:
        raise HTTPException(status_code=503, detail="AutoDock Vina is not installed in this deployment.")
    with tempfile.TemporaryDirectory(prefix="tensora_") as tmp:
        tmpdir = Path(tmp)
        receptor_file = tmpdir / "receptor.pdbqt"
        ligand_file = tmpdir / "ligand.pdbqt"
        receptor_file.write_text(request.receptor_pdbqt, encoding="utf-8")
        ligand_file.write_text(request.ligand_pdbqt, encoding="utf-8")
        try:
            engine = Vina(sf_name="vina", cpu=request.cpu, seed=20261214, verbosity=0)
            engine.set_receptor(str(receptor_file))
            engine.set_ligand_from_file(str(ligand_file))
            engine.compute_vina_maps(
                center=[request.center_x, request.center_y, request.center_z],
                box_size=[request.size_x, request.size_y, request.size_z],
            )
            engine.dock(exhaustiveness=request.exhaustiveness, n_poses=request.num_modes)
            energies = engine.energies(n_poses=request.num_modes)
            scores = [
                {"pose": i + 1, "vina_score_kcal_mol": round(float(row[0]), 3)}
                for i, row in enumerate(energies)
            ]
        except Exception as exc:
            logger.exception("Vina docking failed")
            raise HTTPException(status_code=422, detail=f"AutoDock Vina could not complete docking: {str(exc)[:500]}")
    if not scores:
        raise HTTPException(status_code=500, detail="Vina returned no docking poses.")
    rec = ledger_append(
        "docking_run",
        {"best_pose": scores[0], "num_poses": len(scores)},
        {"engine": "AutoDock Vina", "exhaustiveness": request.exhaustiveness},
    )
    return {
        "status": "completed",
        "engine": "AutoDock Vina",
        "scoring_function": "vina",
        "best_pose": scores[0],
        "poses": scores,
        "interpretation": (
            "Vina scoring-function estimate for this prepared receptor/ligand and search box. "
            "It is not an experimental binding free energy, proof of binding, or clinical evidence."
        ),
        "preparation": "Ligand: ETKDGv3+MMFF+Gasteiger+AD4. Receptor: Gasteiger+AD4+polar H.",
        "parameters": {
            "exhaustiveness": request.exhaustiveness,
            "num_modes": request.num_modes,
            "cpu": request.cpu,
            "center": [request.center_x, request.center_y, request.center_z],
            "box_size": [request.size_x, request.size_y, request.size_z],
        },
        "attestation": {
            "ledger_id": rec["id"], "chain_digest": rec["chain_digest"],
            "prev_digest": rec["prev_digest"], "timestamp": rec["timestamp"],
        },
        "timestamp": utc_now(),
    }


@app.get("/api/v1/verify/chsh")
async def verify_chsh():
    latest = None
    try:
        with sqlite3.connect(LEDGER_DB_PATH) as conn:
            row = conn.execute(
                "SELECT metadata_json, timestamp FROM attestations "
                "WHERE event_type='chsh_simulator_run' ORDER BY id DESC LIMIT 1"
            ).fetchone()
        if row:
            latest = row
    except Exception:
        latest = None

    if latest:
        meta = json.loads(latest[0]) if latest[0] else {}
        return {
            "S": meta.get("S"),
            "S_error": meta.get("S_error"),
            "backend": meta.get("backend", "local-bell-simulator"),
            "job_id": meta.get("job_id", IBM_KINGSTON_JOB_ID),
            "status": "SIMULATOR_MEASURED",
            "patent": PATENT_NUMBER,
            "hardware_verified": False,
            "hardware_execution_recorded": True,
            "ibm_job_id": IBM_KINGSTON_JOB_ID,
            "ibm_processor": IBM_KINGSTON_PROCESSOR,
            "quantum_max": TSURELSON_BOUND,
            "classical_limit": CLASSICAL_BOUND,
            "message": (
                "Latest CHSH result is from a local simulator. IBM Kingston execution "
                "recorded (d8uhvl4bp3hs738628cg); full 4-setting hardware CHSH re-run pending."
            ),
            "timestamp": latest[1],
        }

    return {
        "S": None,
        "S_error": None,
        "backend": None,
        "job_id": IBM_KINGSTON_JOB_ID,
        "status": "NOT_VERIFIED",
        "patent": PATENT_NUMBER,
        "hardware_verified": False,
        "hardware_execution_recorded": True,
        "ibm_job_id": IBM_KINGSTON_JOB_ID,
        "ibm_processor": IBM_KINGSTON_PROCESSOR,
        "quantum_max": TSURELSON_BOUND,
        "classical_limit": CLASSICAL_BOUND,
        "message": (
            "No CHSH simulator run recorded yet. POST /api/v1/verify/chsh/run to measure. "
            "IBM Kingston execution recorded (d8uhvl4bp3hs738628cg); full 4-setting hardware "
            "CHSH re-run pending. hardware_verified is false until that run is recorded."
        ),
        "timestamp": utc_now(),
    }


@app.post("/api/v1/verify/chsh/run", dependencies=[Depends(require_api_key)])
async def verify_chsh_run(request: CHSHRunRequest):
    result = _run_chsh_simulator(shots=request.shots, seed=request.seed)
    rec = ledger_append(
        "chsh_simulator_run",
        {"S": result["S"], "S_error": result["S_error"], "shots": request.shots},
        {
            "backend": result["backend"],
            "hardware_verified": False,
            "job_id": result["job_id"],
            "S": result["S"],
            "S_error": result["S_error"],
        },
    )
    result["ledger_id"] = rec["id"]
    result["chain_digest"] = rec["chain_digest"]
    result["timestamp"] = rec["timestamp"]
    return result


@app.get("/api/v1/apps/moleculemind/status")
async def app_status():
    return {
        "app": "tensora-backend",
        "status": "operational",
        "version": APP_VERSION,
        "rdkit_available": RDKIT_AVAILABLE,
        "vina_available": VINA_AVAILABLE,
        "quantum_verification": "SIMULATOR_MEASURED",
        "hardware_verified": False,
        "ibm_job_id": IBM_KINGSTON_JOB_ID,
        "mps_engine": "CLASSICAL_SMALL_ACTIVE_SPACE_AVAILABLE",
        "patent": PATENT_NUMBER,
        "ledger": ledger_merkle_root(),
        "timestamp": utc_now(),
    }


@app.post("/api/v1/research/chat", dependencies=[Depends(require_api_key)])
async def research_chat(request: ResearchChatRequest):
    gateway = os.getenv("MINDTECH_GATEWAY_URL", "").strip().rstrip("/")
    if not gateway:
        raise HTTPException(status_code=503, detail="MINDTECH_GATEWAY_URL is not configured.")
    payload = {
        "prompt": request.prompt,
        "history": [{"role": m.role, "content": m.content} for m in request.history[-12:]],
        "system_prompt": request.system_prompt or (
            "You are Luvuno, the research assistant for TENSORA. "
            "Separate established evidence, computational predictions, and hypotheses. "
            "Never present docking scores as experimental binding energies or clinical advice."
        ),
    }
    headers = {}
    gateway_key = os.getenv("MINDTECH_GATEWAY_API_KEY", "").strip()
    if gateway_key:
        headers["X-API-Key"] = gateway_key
    try:
        async with httpx.AsyncClient(timeout=60.0) as client:
            response = await client.post(f"{gateway}/api/chat", json=payload, headers=headers)
            response.raise_for_status()
            body = response.json()
    except httpx.HTTPStatusError as exc:
        raise HTTPException(
            status_code=502,
            detail=f"MindTech Gateway returned HTTP {exc.response.status_code}: {exc.response.text[:300]}",
        )
    except httpx.HTTPError:
        raise HTTPException(status_code=502, detail="MindTech Intelligence Gateway could not be reached.")

    telemetry = body.get("telemetry", {}) or {}
    rec = ledger_append(
        "research_chat",
        {"prompt": request.prompt, "history_turns": len(request.history)},
        {"provider": body.get("provider"),
         "quantum_status": telemetry.get("quantum_status", "NOT_VERIFIED")},
    )
    attestation = {
        "ledger_id": rec["id"],
        "prompt_digest": rec["payload_digest"],
        "chain_digest": rec["chain_digest"],
        "prev_digest": rec["prev_digest"],
        "history_turns": len(request.history),
        "gateway_reply_digest": sha256_digest({"reply": body.get("reply", "")}),
        "quantum_status": telemetry.get("quantum_status", "NOT_VERIFIED"),
        "chsh_s": telemetry.get("chsh_s"),
        "hardware_verified": False,
        "timestamp": rec["timestamp"],
    }
    return {
        "gateway": "MindTech Intelligence Router v6.1",
        "result": body,
        "attestation": attestation,
    }


@app.get("/api/v1/ledger/recent")
async def ledger_recent_endpoint(limit: int = 25):
    return {"records": ledger_recent(min(limit, 500))}


@app.get("/api/v1/ledger/merkle")
async def ledger_merkle_endpoint():
    return ledger_merkle_root()


@app.get("/api/v1/ledger/export.md")
async def ledger_export_markdown():
    md = _export_markdown()
    return PlainTextResponse(
        content=md,
        media_type="text/markdown",
        headers={"Content-Disposition": "attachment; filename=tensora-audit.md"},
    )


@app.get("/api/v1/ledger/export.pdf")
async def ledger_export_pdf():
    pdf = _export_pdf_bytes()
    return Response(
        content=pdf,
        media_type="application/pdf",
        headers={"Content-Disposition": "attachment; filename=tensora-audit.pdf"},
    )


# ==============================================================================
# JOB-SCOPED EXPORT ENDPOINTS (v3.2.0 NEW)
# ==============================================================================
@app.post("/api/v1/jobs/export.md")
async def job_export_md(payload: JobExportRequest):
    md = _job_markdown(payload)
    fname = (payload.label or "tensora-job").replace(" ", "_")
    return PlainTextResponse(
        content=md,
        media_type="text/markdown",
        headers={"Content-Disposition": f"attachment; filename={fname}.md"},
    )


@app.post("/api/v1/jobs/export.pdf")
async def job_export_pdf(payload: JobExportRequest):
    pdf = _job_pdf_bytes(payload)
    fname = (payload.label or "tensora-job").replace(" ", "_")
    return Response(
        content=pdf,
        media_type="application/pdf",
        headers={"Content-Disposition": f"attachment; filename={fname}.pdf"},
    )


if __name__ == "__main__":
    import uvicorn
    uvicorn.run("main:app", host="0.0.0.0", port=int(os.getenv("PORT", "10000")), reload=False)
