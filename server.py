from flask import Flask, request, jsonify, send_file
from flask_cors import CORS
from datetime import datetime, timezone
import os
import zipfile
import sqlite3
import shutil
import uuid
import time
import sys
import gc
import io
import traceback
import threading
import hashlib # Nécessaire pour hashlib.sha256
import time


def get_source_key(db_path):
    """Retourne une clé cohérente pour tous les mappings - Version ULTIME"""
    # Normalisation AGGRESSIVE pour garantir l'uniformité
    normalized = os.path.normpath(db_path)

    # Conversion en minuscules pour éviter les problèmes de casse
    normalized = normalized.lower()

    # Conversion des backslashes en forward slashes (Windows → Unix)
    normalized = normalized.replace('\\', '/')

    # Suppression des chemins relatifs et résolution
    normalized = os.path.abspath(normalized)

    # print(f"🔑 NORMALISATION: '{db_path}' → '{normalized}'")
    return normalized


app = Flask(__name__)
app.config['PROPAGATE_EXCEPTIONS'] = True
CORS(app, origins=["https://jwmerge.netlify.app"])

# Plafond d'upload explicite et cohérent avec la page (300 Mo combinés pour
# les deux userData.db + marge multipart). Sans cette ligne, Flask n'a pas de
# limite codée ; on la pose ici pour avoir un message clair plutôt qu'un
# blocage silencieux en cas de très gros fichier. (28/12/2026)
app.config['MAX_CONTENT_LENGTH'] = 400 * 1024 * 1024

# ─── VERSION DU SERVEUR ───────────────────────────────────────────────────────
# À incrémenter à chaque déploiement important. Pour vérifier que le serveur
# en ligne utilise bien la dernière version, ouvrir dans le navigateur :
#   https://web-production-a18d.up.railway.app/version
# (ou l'URL de ton service Render/Railway) : la page doit afficher
# "version": "2.0.0" et le résumé du correctif du 27/12/2026.
APP_VERSION = "2.0.1"
APP_VERSION_DATE = "2026-12-28"
APP_VERSION_NOTES = (
    "v2.0.1 (28/12/2026) : seuil de taille relevé (page 95 Mo -> 300 Mo "
    "combinés, serveur 400 Mo) pour les grosses sauvegardes. Inclut le "
    "correctif v2.0.0 : les 23 triggers LastModified et PRAGMA user_version "
    "(schemaVersion) sont recopiés ; LastModified au format UTC ...Z ; "
    "contrôle qualité avant livraison."
)

UPLOAD_FOLDER = "uploads"
EXTRACT_FOLDER = "extracted"

os.makedirs(UPLOAD_FOLDER, exist_ok=True)
os.makedirs(EXTRACT_FOLDER, exist_ok=True)


def get_current_local_iso8601():
    # CORRECTION (27/12/2026) : JW Library écrit LastModified au format UTC
    # "AAAA-MM-JJTHH:MM:SSZ" (celui des triggers : strftime('%Y-%m-%dT%H:%M:%SZ','now')).
    # L'ancien code écrivait l'heure locale du serveur sans le "Z".
    now_utc = datetime.now(timezone.utc)
    return now_utc.strftime("%Y-%m-%dT%H:%M:%SZ")


def to_jw_lastmodified(value):
    """Normalise une date en format JW Library : AAAA-MM-JJTHH:MM:SSZ (UTC).

    Accepte les formats rencontrés jusqu'ici :
      - "2026-12-25T18:27"        (champ datetime-local de la page, heure locale)
      - "2026-12-25T18:27:00"     (idem, secondes ajoutées côté serveur)
      - "2026-12-25T18:27:00Z"    (déjà au bon format)
      - "2026-12-25T18:27:00+01:00" (avec décalage explicite)
    Les valeurs sans fuseau sont interprétées comme l'heure locale de
    l'utilisateur (celle saisie dans la page) puis converties en UTC.
    """
    if value is None:
        return get_current_local_iso8601()
    txt = str(value).strip()
    if not txt:
        return get_current_local_iso8601()
    # Déjà au format JW Library strict ?
    try:
        datetime.strptime(txt, "%Y-%m-%dT%H:%M:%SZ")
        return txt
    except ValueError:
        pass
    iso = txt[:-1] + "+00:00" if txt.endswith("Z") else txt
    try:
        dt = datetime.fromisoformat(iso)
    except ValueError:
        print(f"⚠️ Date LastModified illisible ({txt!r}) — utilisation de l'heure UTC actuelle.")
        return get_current_local_iso8601()
    if dt.tzinfo is None:
        # Heure locale saisie par l'utilisateur -> conversion en UTC.
        dt = dt.astimezone().astimezone(timezone.utc)
    else:
        dt = dt.astimezone(timezone.utc)
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def copy_db_pragmas(src_conn, dst_conn):
    """Recopie user_version et application_id de la base d'origine.

    PRAGMA user_version vaut 16 dans les sauvegardes JW Library actuelles
    (c'est le 'schemaVersion' du manifest). Une base créée à neuf vaut 0,
    ce qui la rend invalide aux yeux de JW Library (plus de sauvegarde ni
    de restauration possible ensuite). On recopie donc la valeur de la
    base source plutôt que de la coder en dur : le correctif suivra
    automatiquement les futures versions du schéma.
    """
    for pragma in ("user_version", "application_id"):
        try:
            valeur = src_conn.execute(f"PRAGMA {pragma}").fetchone()[0]
            dst_conn.execute(f"PRAGMA {pragma} = {int(valeur)}")
            print(f"🔖 PRAGMA {pragma} copié depuis la base d'origine : {valeur}")
        except Exception as e:
            print(f"⚠️ Impossible de copier PRAGMA {pragma} : {e}")


def finalize_lastmodified(merged_db_path, merge_date):
    """Écrit LastModified au format JW Library (…Z) dans la base fusionnée.

    À appeler en toute fin de fusion : les triggers recopiés depuis la base
    d'origine mettent LastModified à jour à chaque insertion/modification,
    donc la valeur écrite en début de fusion serait écrasée. La table ne
    doit contenir qu'une seule ligne (comme dans une sauvegarde JW Library).

    Subtilité (testée le 27/12/2026) : les triggers de protection
    TR_Raise_Error_Before_Insert/Delete_LastModified interdisent tout
    INSERT et tout DELETE dans LastModified. Si la ligne existe déjà, un
    simple UPDATE suffit. Si la table est vide (cas d'une base neuve),
    on retire temporairement ces deux seuls garde-fous, on insère la date,
    puis on les recrée à l'identique avant de fermer.
    """
    valeur = to_jw_lastmodified(merge_date)
    with sqlite3.connect(merged_db_path, timeout=30) as conn:
        conn.execute("PRAGMA busy_timeout = 5000")
        nb = conn.execute("SELECT COUNT(*) FROM LastModified").fetchone()[0]
        if nb:
            conn.execute("UPDATE LastModified SET LastModified = ?", (valeur,))
        else:
            garde_fous = conn.execute(
                "SELECT name, sql FROM sqlite_master WHERE type='trigger' "
                "AND name IN ('TR_Raise_Error_Before_Insert_LastModified', "
                "             'TR_Raise_Error_Before_Delete_LastModified')"
            ).fetchall()
            for nom, _sql in garde_fous:
                conn.execute(f"DROP TRIGGER IF EXISTS {nom}")
            try:
                conn.execute(
                    "INSERT INTO LastModified (LastModified) VALUES (?)", (valeur,))
            finally:
                for _nom, sql_garde_fou in garde_fous:
                    if sql_garde_fou:
                        conn.execute(sql_garde_fou)
        conn.commit()
    print(f"🕒 LastModified final (format JW Library) : {valeur}")
    return valeur


def verify_merged_db_like_jwlibrary(db_path, base_db_path):
    """Contrôle qualité avant livraison : la base fusionnée doit ressembler
    à une sauvegarde JW Library d'origine (même user_version, mêmes triggers,
    LastModified au format …Z, intégrité OK). Lève une exception sinon,
    pour ne jamais livrer silencieusement une base que JW Library refuserait.
    """
    def _snapshot(path):
        with sqlite3.connect(path, timeout=30) as c:
            uv = c.execute("PRAGMA user_version").fetchone()[0]
            triggers = sorted(r[0] for r in c.execute(
                "SELECT name FROM sqlite_master WHERE type='trigger'"))
            try:
                lm = [r[0] for r in c.execute("SELECT LastModified FROM LastModified")]
            except Exception:
                lm = []
            integrity = c.execute("PRAGMA integrity_check").fetchone()[0]
        return uv, triggers, lm, integrity

    uv_src, trig_src, _, _ = _snapshot(base_db_path)
    uv_dst, trig_dst, lm_dst, integrity = _snapshot(db_path)
    problemes = []
    if uv_dst != uv_src:
        problemes.append(f"PRAGMA user_version = {uv_dst} (attendu {uv_src})")
    if trig_dst != trig_src:
        manquants = [t for t in trig_src if t not in trig_dst]
        en_plus = [t for t in trig_dst if t not in trig_src]
        problemes.append(f"triggers différents (manquants={manquants}, en plus={en_plus})")
    if len(lm_dst) != 1:
        problemes.append(f"LastModified contient {len(lm_dst)} ligne(s) (attendu 1)")
    else:
        try:
            datetime.strptime(lm_dst[0], "%Y-%m-%dT%H:%M:%SZ")
        except Exception:
            problemes.append(f"LastModified pas au format JW Library …Z : {lm_dst[0]!r}")
    if integrity != "ok":
        problemes.append(f"PRAGMA integrity_check = {integrity}")
    print(f"🔍 Contrôle qualité JW Library : user_version={uv_dst}, "
          f"triggers={len(trig_dst)}/{len(trig_src)}, LastModified={lm_dst}, "
          f"integrity_check={integrity}")
    if problemes:
        raise RuntimeError(
            "La base fusionnée ne ressemble pas à une sauvegarde JW Library : "
            + " ; ".join(problemes))
    print("✅ Contrôle qualité JW Library : OK")


def checkpoint_db(db_path):
    try:
        with sqlite3.connect(db_path, timeout=5) as conn: # Ajout de timeout pour la robustesse
            cursor = conn.cursor()
            cursor.execute("PRAGMA wal_checkpoint(FULL)")
            conn.commit() # Le with statement s'occupe du close, mais le commit est nécessaire.
    except Exception as e:
        print(f"Erreur lors du checkpoint de {db_path}: {e}")


def list_tables(db_path):
    """
    Retourne une liste des noms de tables présentes dans la base de données
    spécifiée par 'db_path', en excluant les tables système (commençant par 'sqlite_').
    """
    try:
        with sqlite3.connect(db_path, timeout=5) as conn: # Correction: Utilisation de 'with' avec timeout
            cursor = conn.cursor()
            cursor.execute("""
                SELECT name
                FROM sqlite_master
                WHERE type='table'
                  AND name NOT LIKE 'sqlite_%'
            """)
            tables = [row[0] for row in cursor.fetchall()]
        return tables
    except Exception as e:
        print(f"Erreur lors de la liste des tables de {db_path}: {e}")
        return [] # Retourne une liste vide en cas d'erreur


def merge_independent_media(merged_db_path, file1_db, file2_db):
    """
    Fusion fiable et compatible JW Library de la table IndependentMedia.
    """
    print("\n[FUSION INDEPENDENTMEDIA]")

    mapping = {}

    with sqlite3.connect(merged_db_path) as merged_conn:
        merged_conn.execute("PRAGMA foreign_keys = OFF")
        merged_cursor = merged_conn.cursor()

        # 0. Initialiser le max_id une seule fois avant la boucle
        merged_cursor.execute("SELECT COALESCE(MAX(IndependentMediaId), 0) FROM IndependentMedia")
        current_max_id = merged_cursor.fetchone()[0]

        # 1. Assurer que la table existe dans la base fusionnée
        merged_cursor.execute("""
            CREATE TABLE IF NOT EXISTS IndependentMedia (
                IndependentMediaId INTEGER PRIMARY KEY,
                OriginalFilename   TEXT NOT NULL,
                FilePath           TEXT NOT NULL,
                MimeType           TEXT NOT NULL,
                Hash               TEXT NOT NULL
            ) WITHOUT ROWID;
        """)

        # 2. Assurer un index sur Hash (important pour JW Library)
        merged_cursor.execute("""
            CREATE INDEX IF NOT EXISTS idx_IndependentMedia_Hash
            ON IndependentMedia(Hash);
        """)

        # 3. Fusion des deux fichiers source
        for db_path in (file1_db, file2_db):

            source_key = get_source_key(db_path)
            print(f"Traitement de {source_key}")

            with sqlite3.connect(db_path) as src_conn:
                src_cursor = src_conn.cursor()
                src_cursor.execute("""
                    SELECT IndependentMediaId, OriginalFilename, FilePath, MimeType, Hash
                    FROM IndependentMedia
                """)

                for old_id, orig_fn, file_path, mime, hash_val in src_cursor.fetchall():
                    pass  # log supprimé

                    # 4. Vérifier si média identique déjà présent
                    merged_cursor.execute("""
                        SELECT IndependentMediaId
                        FROM IndependentMedia
                        WHERE OriginalFilename = ?
                          AND FilePath = ?
                          AND Hash = ?
                    """, (orig_fn, file_path, hash_val))

                    existing = merged_cursor.fetchone()

                    if existing:
                        new_id = existing[0]

                    else:
                        current_max_id += 1
                        merged_cursor.execute("""
                                                INSERT INTO IndependentMedia
                                                    (IndependentMediaId, OriginalFilename, FilePath, MimeType, Hash)
                                                VALUES (?, ?, ?, ?, ?)
                                            """, (current_max_id, orig_fn, file_path, mime, hash_val))
                        new_id = current_max_id
                        # print(f"    > Insert nouveau média -> ID {new_id}")

                    # MAPPING PRÉCIS
                    mapping[(source_key, old_id)] = new_id

        merged_conn.commit()

    print("Fusion IndependentMedia terminée.\n")
    return mapping


def read_notes_and_highlights(db_path):
    if not os.path.exists(db_path):
        return {"error": f"Base de données introuvable : {db_path}"}

    # Assurez-vous que checkpoint_db a été mis à jour pour utiliser 'with'
    checkpoint_db(db_path)

    try:
        with sqlite3.connect(db_path, timeout=5) as conn: # Ajout de timeout
            cursor = conn.cursor()

            cursor.execute("""
                SELECT n.NoteId, n.Guid, n.Title, n.Content, n.LocationId, um.UserMarkGuid,
                       n.LastModified, n.Created, n.BlockType, n.BlockIdentifier
                FROM Note n
                LEFT JOIN UserMark um ON n.UserMarkId = um.UserMarkId
            """)
            notes = cursor.fetchall()

            cursor.execute("""
                SELECT UserMarkId, ColorIndex, LocationId, StyleIndex, UserMarkGuid, Version
                FROM UserMark
            """)
            highlights = cursor.fetchall()

        return {"notes": notes, "highlights": highlights}

    except Exception as e:
        print(f"Erreur lors de la lecture de {db_path}: {e}")
        return {"error": f"Erreur de base de données lors de la lecture: {str(e)}"}


def extract_file(file_path, extract_folder):
    zip_path = file_path.replace(".jwlibrary", ".zip")
    if os.path.exists(zip_path):
        os.remove(zip_path)
    os.rename(file_path, zip_path)
    extract_full_path = os.path.join(EXTRACT_FOLDER, extract_folder)
    os.makedirs(extract_full_path, exist_ok=True)
    with zipfile.ZipFile(zip_path, 'r') as zip_ref:
        zip_ref.extractall(extract_full_path)
    return extract_full_path


def create_merged_schema(merged_db_path, base_db_path):
    # Assurez-vous que la fonction checkpoint_db est définie ou importée correctement
    # Elle n'est pas incluse ici car vous voulez une seule fonction à la fois.
    # Cependant, elle est nécessaire au fonctionnement de cette fonction.
    # Pour le test, assurez-vous qu'elle est disponible dans votre environnement.
    # def checkpoint_db(db_path): ... (définition de checkpoint_db)

    # Appel à checkpoint_db (supposée définie/importée)
    checkpoint_db(base_db_path)

    # ─── CORRECTION 27/12/2026 ────────────────────────────────────────────────
    # Avant : on sautait la table LastModified ET tous les triggers dont le
    # SQL contient "LastModified" (les 23 triggers TR_Update_LastModified_*,
    # TR_Raise_Error_Before_*_LastModified...), et PRAGMA user_version restait
    # à 0. Résultat : base fusionnée rejetée par JW Library (plus aucune
    # sauvegarde/restauration possible ensuite, sans message d'erreur).
    # Maintenant : on recopie TOUT le schéma de la base d'origine — tables,
    # index, vues ET triggers — plus user_version/application_id.
    # Les triggers sont créés EN DERNIER pour ne pas se déclencher pendant
    # la copie du schéma (notamment la protection qui interdit d'insérer
    # dans LastModified autrement que par UPDATE).
    # ──────────────────────────────────────────────────────────────────────────
    schema_items = []
    user_version_src = None
    application_id_src = None
    try:
        # Correction: Utilisation de 'with' pour src_conn
        with sqlite3.connect(base_db_path, timeout=5) as src_conn:
            src_cursor = src_conn.cursor()
            src_cursor.execute(
                "SELECT type, name, sql FROM sqlite_master "
                "WHERE type IN ('table', 'index', 'trigger', 'view') "
                "AND name NOT LIKE 'sqlite_%'"
            )
            schema_items = src_cursor.fetchall()
            user_version_src = src_cursor.execute("PRAGMA user_version").fetchone()[0]
            application_id_src = src_cursor.execute("PRAGMA application_id").fetchone()[0]
    except Exception as e:
        print(f"Erreur lors de la lecture du schéma de {base_db_path}: {e}")
        return  # Ou gérer l'erreur de manière appropriée

    try:
        # Correction: Utilisation de 'with' pour merged_conn avec timeout et busy_timeout
        with sqlite3.connect(merged_db_path, timeout=30) as merged_conn:
            merged_conn.execute("PRAGMA busy_timeout = 5000")
            merged_cursor = merged_conn.cursor()

            # 1) Tables, vues et index d'abord (la table LastModified d'origine
            #    est recopiée telle quelle, plus de CREATE TABLE maison).
            # 2) Triggers en dernier : ils ne doivent pas se déclencher
            #    pendant la création du schéma.
            ordered = sorted(schema_items, key=lambda it: 1 if it[0] == 'trigger' else 0)
            for obj_type, name, sql in ordered:
                if sql:
                    try:
                        merged_cursor.execute(sql)
                    except Exception as e:
                        print(f"Erreur lors de la création de {obj_type} '{name}': {e}")
            merged_conn.commit()

            # PRAGMA de la base d'origine (user_version = 16 actuellement).
            if user_version_src is not None:
                merged_cursor.execute(f"PRAGMA user_version = {int(user_version_src)}")
            if application_id_src is not None:
                merged_cursor.execute(f"PRAGMA application_id = {int(application_id_src)}")
            merged_conn.commit()
            print(f"🔖 Schéma recopié depuis {base_db_path} : "
                  f"{len(schema_items)} objets (dont "
                  f"{sum(1 for t, _, _ in schema_items if t == 'trigger')} triggers), "
                  f"user_version={user_version_src}, application_id={application_id_src}")

            merged_cursor.execute(
                "SELECT name FROM sqlite_master WHERE type='table' AND name='PlaylistItemMediaMap'"
            )
            if not merged_cursor.fetchone():
                merged_cursor.execute("""
                    CREATE TABLE PlaylistItemMediaMap (
                        PlaylistItemId   INTEGER NOT NULL,
                        MediaFileId      INTEGER NOT NULL,
                        OrderIndex       INTEGER NOT NULL,
                        PRIMARY KEY (PlaylistItemId, MediaFileId),
                        FOREIGN KEY (PlaylistItemId) REFERENCES PlaylistItem(PlaylistItemId),
                        FOREIGN KEY (MediaFileId)  REFERENCES IndependentMedia(IndependentMediaId)
                    )
                """)
                print("PlaylistItemMediaMap (avec MediaFileId, OrderIndex) créée dans la base fusionnée.")

            merged_conn.commit()
    except Exception as e:
        print(f"Erreur critique lors de la création du schéma fusionné: {e}")


def create_table_if_missing(merged_conn, source_db_paths, table):
    # 'merged_conn' est passée en argument, sa gestion (ouverture/fermeture)
    # est la responsabilité de la fonction appelante.
    cursor = merged_conn.cursor()
    cursor.execute(f"PRAGMA table_info({table})")
    if cursor.fetchone() is None:
        create_sql = None
        for db_path in source_db_paths:
            checkpoint_db(db_path)
            # Correction: Utilisation de 'with' pour src_conn
            try:
                with sqlite3.connect(db_path, timeout=5) as src_conn: # Ajout de timeout
                    src_cursor = src_conn.cursor()
                    src_cursor.execute("SELECT sql FROM sqlite_master WHERE type='table' AND name=?", (table,))
                    row = src_cursor.fetchone()
                    if row and row[0]:
                        create_sql = row[0]
                        break # Sortir de la boucle une fois le SQL trouvé
            except Exception as e:
                print(f"Erreur lors de la lecture du schéma de {table} depuis {db_path}: {e}")
                # Continuer à essayer les autres bases sources en cas d'erreur
                continue

        if create_sql:
            try:
                # 'merged_conn' est utilisée ici, mais elle est gérée par l'appelant
                merged_conn.execute(create_sql)
                print(f"Table {table} créée dans la base fusionnée.")
            except Exception as e:
                print(f"Erreur lors de la création de {table}: {e}")
        else:
            print(f"Aucun schéma trouvé pour la table {table} dans les bases sources.")


def merge_other_tables(merged_db_path, db1_path, db2_path, exclude_tables=None):
    """
    Fusionne toutes les tables restantes (hors celles spécifiées dans exclude_tables)
    dans la base fusionnée de manière idempotente.
    Pour chaque table, la fonction vérifie si une ligne identique (comparaison sur toutes
    les colonnes sauf la clé primaire) est déjà présente avant insertion.
    """
    if exclude_tables is None:
        exclude_tables = ["Note", "UserMark", "Bookmark", "InputField"]

    playlist_tables = ["PlaylistItem", "PlaylistItemLocationMap", "PlaylistItemIndependentMediaMap",
                       "PlaylistItemMarker", "PlaylistItemMarkerBibleVerseMap", "PlaylistItemMarkerParagraphMap",
                       "PlaylistItemAccuracy"]
    exclude_tables.extend(playlist_tables)

    checkpoint_db(db1_path)
    checkpoint_db(db2_path)

    def get_tables(path):
        with sqlite3.connect(path, timeout=5) as conn:
            cursor = conn.cursor()
            cursor.execute("SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'")
            return {row[0] for row in cursor.fetchall()}

    tables1 = get_tables(db1_path)
    tables2 = get_tables(db2_path)
    all_tables = (tables1 | tables2) - set(exclude_tables)

    try:
        with sqlite3.connect(merged_db_path, timeout=30) as merged_conn:
            merged_conn.execute("PRAGMA busy_timeout = 5000")
            merged_cursor = merged_conn.cursor()
            source_db_paths = [db1_path, db2_path]

            for table in all_tables:
                create_table_if_missing(merged_conn, source_db_paths, table)

                merged_cursor.execute(f"PRAGMA table_info({table})")
                columns_info = merged_cursor.fetchall()
                if not columns_info:
                    print(f"❌ Table {table} introuvable dans la DB fusionnée.")
                    continue

                columns = [str(col[1]) for col in columns_info]
                columns_joined = ", ".join(columns)
                placeholders = ", ".join(["?"] * len(columns))

                for source_path in source_db_paths:
                    with sqlite3.connect(source_path, timeout=5) as src_conn:
                        src_cursor = src_conn.cursor()
                        try:
                            src_cursor.execute(f"SELECT * FROM {table}")
                            rows = src_cursor.fetchall()
                        except Exception as e:
                            print(f"⚠️ Erreur lecture de {table} depuis {source_path}: {e}")
                            rows = []

                    for row in rows:
                        if len(columns) > 1:
                            where_clause = " AND ".join([f"{str(col)}=?" for col in columns[1:]])
                            check_query = f"SELECT 1 FROM {table} WHERE {where_clause} LIMIT 1"
                            merged_cursor.execute(check_query, row[1:])
                            exists = merged_cursor.fetchone()
                        else:
                            exists = None

                        if not exists:
                            cur_max = merged_cursor.execute(f"SELECT MAX({str(columns[0])}) FROM {table}").fetchone()[
                                          0] or 0
                            new_id = int(cur_max) + 1
                            new_row = (new_id,) + row[1:]
                            pass  # logs supprimés
                            merged_cursor.execute(
                                f"INSERT INTO {table} ({columns_joined}) VALUES ({placeholders})", new_row
                            )
                        else:
                            pass  # logs supprimés

            merged_conn.commit()

    except Exception as e:
        print(f"❌ Erreur critique générale dans merge_other_tables : {e}")


def merge_bookmarks(merged_db_path, file1_db, file2_db, location_id_map):
    print("\n[FUSION BOOKMARKS - IDÉMPOTENT]")
    mapping = {}

    try:
        with sqlite3.connect(merged_db_path, timeout=30) as conn:
            cursor = conn.cursor()
            conn.execute("PRAGMA busy_timeout = 5000")

            cursor.execute("""
                CREATE TABLE IF NOT EXISTS MergeMapping_Bookmark (
                    SourceDb TEXT,
                    OldID INTEGER,
                    NewID INTEGER,
                    PRIMARY KEY (SourceDb, OldID)
                )
            """)
            conn.commit()

            for db_path in [file1_db, file2_db]:
                source_key = get_source_key(db_path)
                with sqlite3.connect(db_path, timeout=5) as src_conn:
                    src_cursor = src_conn.cursor()

                    src_cursor.execute("SELECT name FROM sqlite_master WHERE type='table' AND name='Bookmark'")
                    if not src_cursor.fetchone():
                        print(f"Aucune table Bookmark trouvée dans {db_path}")
                        continue

                    source_bookmarks = src_cursor.execute("""
                        SELECT BookmarkId, LocationId, PublicationLocationId, Slot, Title,
                               Snippet, BlockType, BlockIdentifier
                        FROM Bookmark
                    """).fetchall()

                for row in source_bookmarks:
                    old_id, loc_id, pub_loc_id, slot, title, snippet, block_type, block_id = row
                    new_id = None # <--- AJOUT : Initialiser new_id ici pour garantir qu'il est toujours défini

                    cursor.execute("""
                        SELECT NewID FROM MergeMapping_Bookmark
                        WHERE SourceDb = ? AND OldID = ?
                    """, (source_key, old_id))
                    res = cursor.fetchone()
                    if res:
                        new_id = res[0] # <--- ASSIGNATION : new_id est défini ici si déjà mappé
                        mapping[(source_key, old_id)] = new_id
                        continue

                    new_loc_id = location_id_map.get((source_key, loc_id), loc_id)
                    new_pub_loc_id = location_id_map.get((source_key, pub_loc_id), pub_loc_id)

                    cursor.execute("SELECT 1 FROM Location WHERE LocationId IN (?, ?)", (new_loc_id, new_pub_loc_id))
                    if len(cursor.fetchall()) != 2:
                        print(f"⚠️ LocationId introuvable pour Bookmark OldID {old_id} dans {db_path} (LocationId {new_loc_id} ou PublicationLocationId {new_pub_loc_id}), ignoré.")
                        continue

                    cursor.execute("""
                        SELECT BookmarkId FROM Bookmark
                        WHERE LocationId = ?
                        AND PublicationLocationId = ?
                        AND Slot = ?
                        AND Title = ?
                        AND IFNULL(Snippet, '') = IFNULL(?, '')
                        AND BlockType = ?
                        AND IFNULL(BlockIdentifier, -1) = IFNULL(?, -1)
                    """, (new_loc_id, new_pub_loc_id, slot, title, snippet, block_type, block_id))

                    existing = cursor.fetchone()

                    if existing:
                        new_id = existing[0] # <--- ASSIGNATION : new_id est défini ici si un doublon est trouvé
                        print(f"⏩ Bookmark identique trouvé (même contenu mais différent emplacement) : OldID {old_id} → NewID {new_id}")
                    else:
                        original_slot = slot
                        while True:
                            cursor.execute("""
                                SELECT 1 FROM Bookmark
                                WHERE PublicationLocationId = ? AND Slot = ?
                            """, (new_pub_loc_id, slot))
                            if not cursor.fetchone():
                                break
                            slot += 1

                        print(f"Insertion Bookmark: OldID {old_id} (slot initial {original_slot} -> {slot}), PubLocId {new_pub_loc_id}, Title='{title}'")
                        cursor.execute("""
                            INSERT INTO Bookmark
                            (LocationId, PublicationLocationId, Slot, Title,
                             Snippet, BlockType, BlockIdentifier)
                            VALUES (?, ?, ?, ?, ?, ?, ?)
                        """, (new_loc_id, new_pub_loc_id, slot, title, snippet, block_type, block_id))
                        new_id = cursor.lastrowid # <--- ASSIGNATION : new_id est défini ici après l'insertion

                    # Seule cette section s'exécute si new_id a été défini par l'un des chemins ci-dessus
                    if new_id is not None: # Vérification supplémentaire pour la robustesse
                        mapping[(source_key, old_id)] = new_id
                        cursor.execute("""
                            INSERT INTO MergeMapping_Bookmark (SourceDb, OldID, NewID)
                            VALUES (?, ?, ?)
                        """, (source_key, old_id, new_id))
                    else:
                        print(f"❌ ERREUR: new_id n'a pas été défini pour Bookmark OldID {old_id} de {db_path}. Ceci ne devrait pas arriver.")

            conn.commit()

        print("✔ Fusion Bookmarks terminée (avec détection de doublons par contenu).")
        return mapping
    except Exception as e:
        print(f"❌ Erreur critique dans merge_bookmarks: {e}")
        import traceback
        traceback.print_exc()
        raise


def merge_notes(merged_db_path, file1_db, file2_db, location_id_map, usermark_guid_map):
    """
    Fusionne la table Note de façon à ne pas écraser les données existantes.
    Si une note avec le même GUID existe déjà mais que le contenu diffère,
    on insère une nouvelle note avec un nouveau GUID et on laisse en place la note existante.
    Renvoie un mapping (SourceDb, OldNoteId) -> NewNoteId
    """
    print("\n=== FUSION DES NOTES (résolution de conflit par insertion) ===")
    inserted = 0
    note_mapping = {}

    # --- MODIFICATION ICI : Utilisation de 'with' pour la connexion principale ---
    try:
        with sqlite3.connect(merged_db_path, timeout=30) as conn: # Ajout de timeout
            cursor = conn.cursor()
            conn.execute("PRAGMA busy_timeout = 5000") # Ajout de busy_timeout

            for db_path in [file1_db, file2_db]:
                source_key = get_source_key(db_path)
                with sqlite3.connect(db_path, timeout=5) as src_conn: # Ajout de timeout
                    src_cursor = src_conn.cursor()
                    # Lire toutes les données de la source AVANT de quitter le bloc 'with'
                    source_notes = src_cursor.execute("""
                        SELECT n.NoteId, n.Guid, um.UserMarkGuid, n.LocationId, n.Title, n.Content,
                               n.LastModified, n.Created, n.BlockType, n.BlockIdentifier
                        FROM Note n
                        LEFT JOIN UserMark um ON n.UserMarkId = um.UserMarkId
                    """).fetchall()

                for (old_note_id, guid, usermark_guid, location_id, title, content,
                     last_modified, created, block_type, block_identifier) in source_notes: # Utilisation des données lues
                    new_location_id = location_id_map.get((source_key, location_id)) if location_id else None
                    new_usermark_id = usermark_guid_map.get(usermark_guid) if usermark_guid else None

                    # On garde les notes même si LocationId est NULL (notes créées manuellement)
                    if location_id is not None and new_location_id is None:
                        print(f"⚠️ LocationId non trouvé pour Note guid={guid} (source: {db_path}) → ignorée.")
                        continue

                    # Vérifier si le GUID existe déjà
                    cursor.execute("SELECT NoteId, Title, Content FROM Note WHERE Guid = ?", (guid,))
                    existing = cursor.fetchone()

                    if existing:
                        existing_note_id, existing_title, existing_content = existing
                        if existing_title == title and existing_content == content:
                            note_mapping[(source_key, old_note_id)] = existing_note_id
                            continue
                        else:
                            new_guid = str(uuid.uuid4())
                            print(f"Conflit pour Note guid={guid} (source: {db_path}). "
                                  f"Insertion d'une nouvelle note avec nouveau GUID {new_guid}.")
                            guid_to_insert = new_guid
                    else:
                        guid_to_insert = guid

                    cursor.execute("""
                        INSERT INTO Note
                        (Guid, UserMarkId, LocationId, Title, Content,
                         LastModified, Created, BlockType, BlockIdentifier)
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """, (
                        guid_to_insert,
                        new_usermark_id,
                        new_location_id,
                        title,
                        content,
                        last_modified,
                        created,
                        block_type,
                        block_identifier
                    ))
                    new_note_id = cursor.lastrowid
                    note_mapping[(source_key, old_note_id)] = new_note_id
                    inserted += 1

            conn.commit()
            print(f"✅ Total notes insérées: {inserted}")
            return note_mapping
    except Exception as e:
        print(f"❌ Erreur critique dans merge_notes: {e}")
        import traceback
        traceback.print_exc()
        raise


def merge_usermark_with_id_relabeling(merged_db_path, source_db_path, location_id_map):
    conn_merged = sqlite3.connect(merged_db_path)
    cur_merged = conn_merged.cursor()

    # Récupère les IDs existants pour éviter les conflits
    cur_merged.execute("SELECT UserMarkId FROM UserMark")
    existing_ids = set(row[0] for row in cur_merged.fetchall())
    current_max_id = max(existing_ids) if existing_ids else 0

    # Charge les données source
    conn_source = sqlite3.connect(source_db_path)
    cur_source = conn_source.cursor()
    cur_source.execute("SELECT UserMarkId, ColorIndex, LocationId, StyleIndex, UserMarkGuid, Version FROM UserMark")
    source_rows = cur_source.fetchall()
    conn_source.close()

    # Création du mapping UserMarkId (si conflits)
    replacements = {}
    for row in source_rows:
        old_id = row[0]
        if old_id in existing_ids:
            current_max_id += 1
            new_id = current_max_id
            replacements[old_id] = new_id
        else:
            replacements[old_id] = old_id
            existing_ids.add(old_id)

    # Insertion dans la base fusionnée avec LocationId mappé
    for row in source_rows:
        old_id = row[0]
        new_id = replacements[old_id]
        ColorIndex = row[1]
        LocationId = row[2]
        StyleIndex = row[3]
        UserMarkGuid = row[4]
        Version = row[5]

        # Mapping du LocationId
        source_key = get_source_key(source_db_path)
        mapped_loc_id = location_id_map.get((source_key, LocationId), LocationId)

        try:
            cur_merged.execute("""
                INSERT INTO UserMark (UserMarkId, ColorIndex, LocationId, StyleIndex, UserMarkGuid, Version)
                VALUES (?, ?, ?, ?, ?, ?)
            """, (new_id, ColorIndex, mapped_loc_id, StyleIndex, UserMarkGuid, Version))
        except Exception as e:
            print(f"Erreur insertion UserMark old_id={old_id}, new_id={new_id}: {e}")

    conn_merged.commit()
    conn_merged.close()
    return replacements


def merge_blockrange_from_two_sources(merged_db_path, file1_db, file2_db):
    print("\n=== FUSION BLOCKRANGE ===")

    try:
        with sqlite3.connect(merged_db_path) as dest_conn:
            dest_conn.execute("PRAGMA busy_timeout = 10000")
            dest_cursor = dest_conn.cursor()

            # 1) Vérification initiale
            dest_cursor.execute("SELECT COUNT(*) FROM BlockRange")
            print(f"BlockRanges initiaux: {dest_cursor.fetchone()[0]}")

            # 2) Récupération des mappings
            dest_cursor.execute("SELECT UserMarkId, UserMarkGuid FROM UserMark")
            usermark_guid_map = {guid: uid for uid, guid in dest_cursor.fetchall()}
            # print(f"UserMark GUIDs: {usermark_guid_map}")

            # 3) Traitement des sources
            for db_path in [file1_db, file2_db]:
                print(f"\nTraitement de {db_path}")
                try:
                    with sqlite3.connect(db_path) as src_conn:
                        src_cursor = src_conn.cursor()
                        src_cursor.execute("""
                            SELECT br.BlockType, br.Identifier, br.StartToken, br.EndToken, um.UserMarkGuid
                            FROM BlockRange br
                            JOIN UserMark um ON br.UserMarkId = um.UserMarkId
                            ORDER BY br.BlockType, br.Identifier
                        """)
                        rows = src_cursor.fetchall()

                        for row in rows:
                            block_type, identifier, start_token, end_token, usermark_guid = row
                            new_usermark_id = usermark_guid_map.get(usermark_guid)

                            if not new_usermark_id:
                                continue

                            try:
                                dest_cursor.execute("""
                                    SELECT 1 FROM BlockRange
                                    WHERE BlockType=? AND Identifier=? AND UserMarkId=?
                                    AND StartToken=? AND EndToken=?
                                """, (block_type, identifier, new_usermark_id, start_token, end_token))

                                if dest_cursor.fetchone():
                                    # print(f"⏩ Existe déjà: {row}")
                                    continue

                                dest_cursor.execute("""
                                    INSERT INTO BlockRange
                                    (BlockType, Identifier, StartToken, EndToken, UserMarkId)
                                    VALUES (?, ?, ?, ?, ?)
                                """, (block_type, identifier, start_token, end_token, new_usermark_id))

                                # print(f"✅ Inserté: {row}")

                            except sqlite3.IntegrityError as e:
                                print(f"❌ Erreur intégrité: {e}")
                                print(f"Ligne problématique: {row}")
                                dest_cursor.execute("PRAGMA foreign_key_check")
                                print("Problèmes clés étrangères:", dest_cursor.fetchall())
                                return False

                except Exception as e:
                    print(f"❌ Erreur lors du traitement de {db_path}: {e}")
                    return False

            # ✅ Après avoir traité les deux fichiers, on fait 1 seul commit
            try:
                dest_conn.commit()
                print(f"✅ Commit global effectué après tous les fichiers")
            except Exception as e:
                print(f"❌ Erreur critique pendant commit final : {e}")
                return False

    except Exception as e:
        print(f"❌ Erreur critique générale dans merge_blockrange_from_two_sources : {e}")
        return False

    return True


def merge_inputfields(merged_db_path, file1_db, file2_db, location_id_map):
    print("\n[🔁 PURGE + FUSION INPUTFIELD - REMAP COMPLET]")
    inserted_count = 0
    missing_count = 0

    # Lire toutes les données à réinsérer
    all_rows = []  # [(source_db, old_loc_id, tag, value)]

    for db_path in [file1_db, file2_db]:
        try:
            with sqlite3.connect(db_path) as src_conn:
                src_cursor = src_conn.cursor()
                src_cursor.execute("SELECT LocationId, TextTag, Value FROM InputField")
                for loc_id, tag, value in src_cursor.fetchall():
                    value = value if value is not None else ''
                    all_rows.append((db_path, loc_id, tag, value))
        except Exception as e:
            print(f"⚠️ Erreur lecture InputField depuis {db_path}: {e}")
            continue

    with sqlite3.connect(merged_db_path, timeout=10, check_same_thread=False) as conn:
        cursor = conn.cursor()

        # Supprimer toutes les anciennes lignes fusionnées
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS MergeMapping_InputField (
                SourceDb TEXT,
                OldLocationId INTEGER,
                TextTag TEXT,
                Value TEXT,
                PRIMARY KEY (SourceDb, OldLocationId, TextTag)
            )
        """)
        print("🧹 Suppression des anciennes données InputField fusionnées...")
        cursor.execute("""
            DELETE FROM InputField
            WHERE (LocationId, TextTag) IN (
                SELECT LocationId, TextTag
                FROM MergeMapping_InputField
            )
        """)
        cursor.execute("DELETE FROM MergeMapping_InputField")

        # Réinsertion propre
        for db_path, loc_id, tag, value in all_rows:
            source_key = get_source_key(db_path)
            mapped_loc = location_id_map.get((source_key, loc_id))
            if mapped_loc is None:
                print(f"❌ LocationId {loc_id} (depuis {db_path}) non mappé — ligne ignorée")
                missing_count += 1
                continue

            try:
                cursor.execute("""
                    INSERT INTO InputField (LocationId, TextTag, Value)
                    VALUES (?, ?, ?)
                """, (mapped_loc, tag, value))
                inserted_count += 1
                cursor.execute("""
                    INSERT INTO MergeMapping_InputField (SourceDb, OldLocationId, TextTag, Value)
                    VALUES (?, ?, ?, ?)
                """, (source_key, loc_id, tag, value))
            except sqlite3.IntegrityError as e:
                pass  # conflit silencieux

        conn.commit()

    print("\n=== [INPUTFIELD FINAL] ===")
    print(f"✅ Lignes réinsérées   : {inserted_count}")
    print(f"❌ LocationId manquants : {missing_count}")


def debug_playlist_mappings(merged_db_path):
    """
    Debug complet des mappings Playlist - VERSION CORRIGÉE
    """
    print("🔴 DEBUG: Fonction debug_playlist_mappings APPELEE")
    print("\n=== 🐛 DEBUG CRITIQUE PLAYLIST MAPPINGS ===")

    try:
        with sqlite3.connect(merged_db_path) as conn:
            cursor = conn.cursor()

            # 1. Compter les PlaylistItems avec et sans mappings - VERSION SIMPLIFIÉE
            cursor.execute("SELECT COUNT(*) FROM PlaylistItem")
            total = cursor.fetchone()[0]
            print(f"📊 PlaylistItem TOTAL: {total}")

            cursor.execute("SELECT COUNT(*) FROM PlaylistItemLocationMap")
            with_location = cursor.fetchone()[0]
            print(f"📍 PlaylistItemLocationMap count: {with_location}")

            cursor.execute("SELECT COUNT(*) FROM PlaylistItemIndependentMediaMap")
            with_media = cursor.fetchone()[0]
            print(f"🎵 PlaylistItemIndependentMediaMap count: {with_media}")

            # 2. Compter les orphelins
            cursor.execute("""
                SELECT COUNT(*) 
                FROM PlaylistItem pi
                WHERE pi.PlaylistItemId NOT IN (
                    SELECT PlaylistItemId FROM PlaylistItemLocationMap
                    UNION  
                    SELECT PlaylistItemId FROM PlaylistItemIndependentMediaMap
                )
            """)
            orphaned = cursor.fetchone()[0]
            print(f"🚫 PlaylistItem orphelins (sans mapping): {orphaned}")

            # 3. Vérifier les LocationId valides
            cursor.execute("""
                SELECT COUNT(*) 
                FROM PlaylistItemLocationMap plm
                JOIN Location l ON plm.LocationId = l.LocationId
            """)
            valid_location_mappings = cursor.fetchone()[0]
            print(f"✅ LocationMap valides: {valid_location_mappings}")

            # 4. Vérifier les MediaId valides
            cursor.execute("""
                SELECT COUNT(*) 
                FROM PlaylistItemIndependentMediaMap pim
                JOIN IndependentMedia im ON pim.IndependentMediaId = im.IndependentMediaId
            """)
            valid_media_mappings = cursor.fetchone()[0]
            print(f"✅ MediaMap valides: {valid_media_mappings}")

            # 5. DIAGNOSTIC FINAL
            print(f"\n🎯 DIAGNOSTIC FINAL:")
            if orphaned == total:
                print("❌ CATASTROPHE: TOUS les PlaylistItem sont orphelins!")
            elif valid_location_mappings == 0 and valid_media_mappings == 0:
                print("❌ PROBLEME: Tous les mappings pointent vers des IDs invalides!")
            elif valid_location_mappings + valid_media_mappings < total:
                print(
                    f"⚠️  PROBLEME: Seulement {valid_location_mappings + valid_media_mappings}/{total} PlaylistItem sont valides")
            else:
                print("✅ STRUCTURE BONNE: Le problème est ailleurs")

            # Vérification Tags/TagMap playlists
        cursor.execute("SELECT COUNT(*) FROM Tag WHERE Type = 2")
        playlist_tags = cursor.fetchone()[0]
        print(f"🏷️ Tags de type playlist (Type=2): {playlist_tags}")

        cursor.execute("""
                                SELECT COUNT(*) FROM TagMap 
                                WHERE PlaylistItemId IS NOT NULL
                            """)
        tagmap_links = cursor.fetchone()[0]
        print(f"🔗 TagMap avec PlaylistItemId: {tagmap_links}")

        cursor.execute("""
                                SELECT t.Name, COUNT(tm.PlaylistItemId) as items
                                FROM Tag t
                                LEFT JOIN TagMap tm ON t.TagId = tm.TagId AND tm.PlaylistItemId IS NOT NULL
                                WHERE t.Type = 2
                                GROUP BY t.TagId, t.Name
                            """)
        for name, count in cursor.fetchall():
            print(f"   📋 Playlist '{name}': {count} items")

    except Exception as e:
        print(f"❌ ERREUR dans debug_playlist_mappings: {e}")
        import traceback
        traceback.print_exc()


def remove_orphaned_playlist_items(merged_db_path):
    """
    Supprime les PlaylistItem qui n'ont aucun mapping
    et liste les orphelins pour le débogage.
    """
    print("\n[🧹 SUPPRESSION PLAYLISTITEM ORPHELINS]")

    try:
        with sqlite3.connect(merged_db_path) as conn:
            cursor = conn.cursor()

            # Requête pour identifier les PlaylistItem orphelins
            # NOUVEAU CODE (CORRECTIF FINAL)
            orphan_query = """
                SELECT pi.PlaylistItemId, pi.Label
                FROM PlaylistItem pi
                WHERE pi.PlaylistItemId NOT IN (
                    SELECT PlaylistItemId FROM PlaylistItemLocationMap
                    UNION  
                    SELECT PlaylistItemId FROM PlaylistItemIndependentMediaMap
                )
            """

            # 1. Compter avant suppression
            cursor.execute(f"SELECT COUNT(*) FROM ({orphan_query})")
            orphaned_count = cursor.fetchone()[0]

            if orphaned_count > 0:
                print("\n--- 🚨 DÉTAIL DES PLAYLISTITEM ORPHELINS (Avant Suppression) 🚨 ---")

                # 2. Lister les orphelins (Ajout pour le débogage)
                # Note: On sélectionne les champs importants pour le diagnostic
                cursor.execute(orphan_query)
                orphans = cursor.fetchall()

                for item_id, label in orphans:  # Seulement deux colonnes sélectionnées
                    print(f"🚫 Orphelin ID: {item_id}, Titre: '{label[:50]}...' (Pas de lien Media/Loc)")

                print("----------------------------------------------------------------")

                # 3. Supprimer les orphelins
                # Note: La requête DELETE doit utiliser la même logique d'identification
                # (ici on ne change pas votre DELETE car elle était correcte)
                cursor.execute("""
                    DELETE FROM PlaylistItem
                    WHERE PlaylistItemId NOT IN (
                        SELECT PlaylistItemId FROM PlaylistItemLocationMap
                        UNION  
                        SELECT PlaylistItemId FROM PlaylistItemIndependentMediaMap
                    )
                """)
                conn.commit()
                print(f"✅ {orphaned_count} PlaylistItem orphelins supprimés")
            else:
                print("✅ Aucun PlaylistItem orphelin trouvé")

    except Exception as e:
        print(f"❌ Erreur suppression PlaylistItem orphelins: {e}")


def debug_playlist_content(merged_db_path):
    """
    Debug du contenu réel des playlists
    """
    print("\n=== 🔍 DEBUG CONTENU PLAYLIST ===")

    try:
        with sqlite3.connect(merged_db_path) as conn:
            cursor = conn.cursor()

            # 1. Vérifier les 5 premiers PlaylistItem avec leur contenu
            print("📋 5 PREMIERS PLAYLISTITEM AVEC CONTENU:")
            cursor.execute("""
                SELECT 
                    pi.PlaylistItemId,
                    pi.Label,
                    CASE 
                        WHEN plm.LocationId IS NOT NULL THEN 'Location: ' || plm.LocationId
                        WHEN pim.IndependentMediaId IS NOT NULL THEN 'Media: ' || pim.IndependentMediaId
                        ELSE 'ORPHELIN'
                    END as content_type
                FROM PlaylistItem pi
                LEFT JOIN PlaylistItemLocationMap plm ON pi.PlaylistItemId = plm.PlaylistItemId
                LEFT JOIN PlaylistItemIndependentMediaMap pim ON pi.PlaylistItemId = pim.PlaylistItemId
                WHERE plm.LocationId IS NOT NULL OR pim.IndependentMediaId IS NOT NULL
                LIMIT 5
            """)

            for item_id, label, content_type in cursor.fetchall():
                print(f"   🎵 Item {item_id}: '{label}' → {content_type}")

            # 2. Vérifier si les Locations pointent vers du contenu valide
            print("\n📍 VÉRIFICATION LOCATIONS:")
            cursor.execute("""
                SELECT DISTINCT l.KeySymbol, l.BookNumber, l.ChapterNumber
                FROM PlaylistItemLocationMap plm
                JOIN Location l ON plm.LocationId = l.LocationId
                LIMIT 3
            """)
            locations = cursor.fetchall()
            for key_symbol, book, chapter in locations:
                print(f"   📖 {key_symbol} {book}:{chapter}")

            # 3. Vérifier si les Médias pointent vers des fichiers valides
            print("\n🎵 VÉRIFICATION MÉDIAS:")
            cursor.execute("""
                SELECT DISTINCT im.OriginalFilename, im.MimeType
                FROM PlaylistItemIndependentMediaMap pim
                JOIN IndependentMedia im ON pim.IndependentMediaId = im.IndependentMediaId
                LIMIT 3
            """)
            medias = cursor.fetchall()
            for filename, mime_type in medias:
                print(f"   📁 {filename} ({mime_type})")

    except Exception as e:
        print(f"❌ Erreur debug contenu: {e}")


def update_location_references(merged_db_path, location_replacements):
    try:
        # Correction: Utilisation de 'with' pour la connexion principale
        with sqlite3.connect(merged_db_path, timeout=30) as conn: # Ajout de timeout
            conn.execute("PRAGMA busy_timeout = 5000") # Ajout de busy_timeout
            cursor = conn.cursor()

            for old_loc, new_loc in location_replacements.items():
                # 🔁 Mise à jour Bookmark.LocationId
                try:
                    cursor.execute("UPDATE Bookmark SET LocationId = ? WHERE LocationId = ?", (new_loc, old_loc))
                    # print(f"Bookmark LocationId mis à jour: {old_loc} -> {new_loc}")
                except Exception as e:
                    print(f"Erreur mise à jour Bookmark LocationId {old_loc}: {e}")

                # 🔁 Mise à jour Bookmark.PublicationLocationId avec conflit Slot
                try:
                    cursor.execute("""
                        SELECT BookmarkId, Slot FROM Bookmark
                        WHERE PublicationLocationId = ?
                    """, (old_loc,))
                    rows = cursor.fetchall()

                    for bookmark_id, slot in rows:
                        cursor.execute("""
                            SELECT 1 FROM Bookmark
                            WHERE PublicationLocationId = ? AND Slot = ? AND BookmarkId != ?
                        """, (new_loc, slot, bookmark_id))
                        conflict = cursor.fetchone()

                        if conflict:
                            print(f"⚠️ Mise à jour ignorée pour Bookmark ID {bookmark_id} (conflit avec PublicationLocationId={new_loc}, Slot={slot})")
                        else:
                            cursor.execute("""
                                UPDATE Bookmark
                                SET PublicationLocationId = ?
                                WHERE BookmarkId = ?
                            """, (new_loc, bookmark_id))

                except Exception as e:
                    print(f"Erreur sécurisée mise à jour PublicationLocationId {old_loc}: {e}")

                # 🔁 Mise à jour PlaylistItemLocationMap sécurisée
                try:
                    cursor.execute("""
                        SELECT PlaylistItemId FROM PlaylistItemLocationMap
                        WHERE LocationId = ?
                    """, (old_loc,))
                    rows = cursor.fetchall()

                    for playlist_item_id, in rows:
                        cursor.execute("""
                            SELECT 1 FROM PlaylistItemLocationMap
                            WHERE PlaylistItemId = ? AND LocationId = ?
                        """, (playlist_item_id, new_loc))
                        conflict = cursor.fetchone()

                        if conflict:
                            print(
                                f"⏩ Conflit PlaylistItemLocationMap ignoré: ItemId={playlist_item_id}, LocationId {old_loc} → {new_loc} (doublon existant)")

                except Exception as e:
                    print(f"Erreur mise à jour PlaylistItemLocationMap pour {old_loc} -> {new_loc}: {e}")

            conn.commit() # Le commit est maintenant à l'intérieur du bloc 'with conn:'

    except Exception as e:
        print(f"❌ Erreur critique dans update_location_references : {e}")
        import traceback
        traceback.print_exc()
        raise # Re-lancer l'exception pour que l'erreur soit propagée


def merge_usermark_from_sources(merged_db_path, file1_db, file2_db, location_id_map):
    print("\n[FUSION USERMARK - IDÉMPOTENTE]")
    mapping = {}

    # --- MODIFICATION ICI : Utiliser 'with' pour la connexion principale ---
    try: # Ajout d'un try/except pour capturer les erreurs de connexion/opération
        with sqlite3.connect(merged_db_path, timeout=30) as conn: # Ajout de timeout pour la robustesse
            cursor = conn.cursor()
            conn.execute("PRAGMA busy_timeout = 5000") # Ajout de busy_timeout pour les requêtes

            # Créer la table de mapping
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS MergeMapping_UserMark (
                    SourceDb TEXT,
                    OldUserMarkId INTEGER,
                    NewUserMarkId INTEGER,
                    PRIMARY KEY (SourceDb, OldUserMarkId)
                )
            """)
            conn.commit() # Commit de la création de table

            # Récupérer le dernier UserMarkId existant
            cursor.execute("SELECT COALESCE(MAX(UserMarkId), 0) FROM UserMark")
            max_id = cursor.fetchone()[0]

            for db_path in [file1_db, file2_db]:
                source_key = get_source_key(db_path)
                with sqlite3.connect(db_path, timeout=5) as src_conn: # Ajout de timeout
                    src_cursor = src_conn.cursor()
                    src_cursor.execute("""
                        SELECT UserMarkId, ColorIndex, LocationId, StyleIndex, UserMarkGuid, Version
                        FROM UserMark
                    """)
                    rows = src_cursor.fetchall()

                    for old_um_id, color, loc_id, style, guid, version in rows:
                        # Vérifier si déjà mappé
                        cursor.execute("""
                            SELECT NewUserMarkId FROM MergeMapping_UserMark
                            WHERE SourceDb = ? AND OldUserMarkId = ?
                        """, (source_key, old_um_id))
                        res = cursor.fetchone()
                        if res:
                            mapping[(source_key, old_um_id)] = res[0]
                            mapping[guid] = res[0]
                            continue

                        # Appliquer mapping LocationId
                        new_loc = location_id_map.get((source_key, loc_id), loc_id) if loc_id is not None else None

                        # Vérifier si le GUID existe déjà et récupérer toutes ses données
                        cursor.execute("""
                            SELECT UserMarkId, ColorIndex, LocationId, StyleIndex, Version
                            FROM UserMark WHERE UserMarkGuid = ?
                        """, (guid,))
                        existing = cursor.fetchone()

                        if existing:
                            existing_id, existing_color, existing_loc, existing_style, existing_version = existing

                            # Si toutes les données sont identiques, réutiliser l'ID existant
                            if (color, new_loc, style, version) == (
                            existing_color, existing_loc, existing_style, existing_version):
                                new_um_id = existing_id
                                # print(f"⏩ UserMark guid={guid} déjà présent (identique), réutilisé (ID={new_um_id})")
                            else:
                                # Données différentes - générer un nouveau GUID
                                new_guid = str(uuid.uuid4())
                                max_id += 1
                                new_um_id = max_id
                                cursor.execute("""
                                    INSERT INTO UserMark (UserMarkId, ColorIndex, LocationId, StyleIndex, UserMarkGuid, Version)
                                    VALUES (?, ?, ?, ?, ?, ?)
                                """, (new_um_id, color, new_loc, style, new_guid, version))
                                print(
                                    f"⚠️ Conflit UserMark guid={guid}, nouvelle entrée créée avec nouveau GUID (NewID={new_um_id})")
                        else:
                            # Nouvel enregistrement
                            max_id += 1
                            new_um_id = max_id
                            cursor.execute("""
                                INSERT INTO UserMark (UserMarkId, ColorIndex, LocationId, StyleIndex, UserMarkGuid, Version)
                                VALUES (?, ?, ?, ?, ?, ?)
                            """, (new_um_id, color, new_loc, style, guid, version))
                            # print(f"✅ Insertion UserMark guid={guid}, NewID={new_um_id}")

                        # Mise à jour des mappings
                        mapping[(source_key, old_um_id)] = new_um_id
                        mapping[guid] = new_um_id
                        cursor.execute("""
                            INSERT OR REPLACE INTO MergeMapping_UserMark (SourceDb, OldUserMarkId, NewUserMarkId)
                            VALUES (?, ?, ?)
                        """, (source_key, old_um_id, new_um_id))

            conn.commit() # Commit de toutes les insertions/mises à jour dans la base fusionnée
        print("Fusion UserMark terminée (idempotente).")
        return mapping
    except Exception as e:
        print(f"❌ Erreur critique dans merge_usermark_from_sources: {e}")
        import traceback
        traceback.print_exc()
        raise # Re-lancer l'exception pour qu'elle soit capturée par le try/except de merge_data


def insert_usermark_if_needed(conn, usermark_tuple):
    """
    Insère ou met à jour un UserMark si besoin.
    usermark_tuple = (UserMarkId, ColorIndex, LocationId, StyleIndex, UserMarkGuid, Version)
    """
    (um_id, color, loc, style, guid, version) = usermark_tuple

    cur = conn.cursor()

    # Vérifie s'il existe déjà un UserMark avec ce GUID
    existing = cur.execute("""
        SELECT UserMarkId, ColorIndex, LocationId, StyleIndex, Version 
        FROM UserMark 
        WHERE UserMarkGuid = ?
    """, (guid,)).fetchone()

    if existing:
        existing_id, ex_color, ex_loc, ex_style, ex_version = existing

        if (ex_color, ex_loc, ex_style, ex_version) == (color, loc, style, version):
            # Identique -> rien à faire
            print(f"⏩ UserMark guid={guid} déjà présent et identique, insertion ignorée.")
            return

        # Sinon : on fait un UPDATE pour aligner
        print(f"⚠️ Conflit détecté pour UserMark guid={guid}. Mise à jour des champs.")
        cur.execute("""
            UPDATE UserMark
            SET ColorIndex = ?, LocationId = ?, StyleIndex = ?, Version = ?
            WHERE UserMarkGuid = ?
        """, (color, loc, style, version, guid))
    else:
        # N'existe pas → insertion
        try:
            cur.execute("""
                INSERT INTO UserMark (UserMarkId, ColorIndex, LocationId, StyleIndex, UserMarkGuid, Version)
                VALUES (?, ?, ?, ?, ?, ?)
            """, (um_id, color, loc, style, guid, version))
            print(f"✅ UserMark guid={guid} inséré avec ID={um_id}")
        except Exception as e:
            print(f"❌ Erreur lors de l'insertion du UserMark guid={guid}: {e}")


def merge_location_from_sources(merged_db_path, file1_db, file2_db):
    """
    Fusionne les enregistrements de la table Location depuis file1 et file2
    dans la base fusionnée de façon idempotente.
    Retourne un dictionnaire {(source_db, old_id) : new_id}.
    """
    print("\n[FUSION LOCATION - IDÉMPOTENTE]")

    def read_locations(db_path):
        source_key = get_source_key(db_path)
        with sqlite3.connect(db_path) as conn:
            cur = conn.cursor()
            cur.execute("""
                SELECT LocationId, BookNumber, ChapterNumber, DocumentId, Track,
                       IssueTagNumber, KeySymbol, MepsLanguage, Type, Title
                FROM Location
            """)
            return [(source_key,) + row for row in cur.fetchall()]

    # Lecture combinée des deux fichiers
    locations = read_locations(file1_db) + read_locations(file2_db)

    # Connexion à la base fusionnée
    with sqlite3.connect(merged_db_path) as conn:
        cur = conn.cursor()

        # Créer la table de mapping MergeMapping_Location si absente
        cur.execute("""
            CREATE TABLE IF NOT EXISTS MergeMapping_Location (
                SourceDb TEXT,
                OldID INTEGER,
                NewID INTEGER,
                PRIMARY KEY (SourceDb, OldID)
            )
        """)
        conn.commit()

        # Récupérer le plus grand LocationId existant
        cur.execute("SELECT COALESCE(MAX(LocationId), 0) FROM Location")
        current_max_id = cur.fetchone()[0]

        location_id_map = {}

        for entry in locations:
            db_source, old_loc_id, book_num, chap_num, doc_id, track, issue, key_sym, meps_lang, loc_type, title = entry

            # Vérifie si ce Location a déjà été fusionné
            cur.execute("""
                SELECT NewID FROM MergeMapping_Location
                WHERE SourceDb = ? AND OldID = ?
            """, (db_source, old_loc_id))
            res = cur.fetchone()
            if res:
                new_id = res[0]
                location_id_map[(db_source, old_loc_id)] = new_id
                continue

            # Recherche d'une correspondance exacte (même contenu) avec gestion des NULL
            cur.execute("""
                SELECT LocationId FROM Location
                WHERE 
                    BookNumber IS ? AND
                    ChapterNumber IS ? AND
                    DocumentId IS ? AND
                    Track IS ? AND
                    IssueTagNumber = ? AND
                    KeySymbol IS ? AND
                    MepsLanguage IS ? AND
                    Type = ? AND
                    Title IS ?
            """, (book_num, chap_num, doc_id, track, issue, key_sym, meps_lang, loc_type, title))

            existing = cur.fetchone()

            if existing:
                new_id = existing[0]
            else:
                # Pas trouvée → insertion
                current_max_id += 1
                new_id = current_max_id
                try:
                    cur.execute("""
                        INSERT INTO Location
                        (LocationId, BookNumber, ChapterNumber, DocumentId, Track,
                         IssueTagNumber, KeySymbol, MepsLanguage, Type, Title)
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """, (new_id, book_num, chap_num, doc_id, track, issue, key_sym, meps_lang, loc_type, title))
                except sqlite3.IntegrityError as e:
                    print(f"❌ Erreur insertion Location OldID={old_loc_id}: {e}")
                    continue

            # Mapping ajouté
            location_id_map[(db_source, old_loc_id)] = new_id

            # Ajout du mapping dans MergeMapping_Location
            cur.execute("""
                INSERT OR IGNORE INTO MergeMapping_Location (SourceDb, OldID, NewID)
                VALUES (?, ?, ?)
            """, (db_source, old_loc_id, new_id))

        conn.commit()

    print("✔ Fusion Location terminée.")
    return location_id_map


@app.route('/upload', methods=['GET', 'POST'])
def upload_files():
    if request.method == 'GET':
        response = jsonify({"message": "Route /upload fonctionne (GET) !"})
        response.headers.add("Access-Control-Allow-Origin", "*")
        return response, 200

    if 'file1' not in request.files or 'file2' not in request.files:
        return jsonify({"error": "Veuillez envoyer deux fichiers userData.db"}), 400

    file1 = request.files['file1']
    file2 = request.files['file2']

    # Définir les dossiers d'extraction (où sera placé chaque fichier userData.db)
    extracted1 = os.path.join("extracted", "file1_extracted")
    extracted2 = os.path.join("extracted", "file2_extracted")

    os.makedirs(extracted1, exist_ok=True)
    os.makedirs(extracted2, exist_ok=True)

    # Supprimer les anciens fichiers s'ils existent
    file1_path = os.path.join(extracted1, "userData.db")
    file2_path = os.path.join(extracted2, "userData.db")

    if os.path.exists(file1_path):
        os.remove(file1_path)
    if os.path.exists(file2_path):
        os.remove(file2_path)

    # Sauvegarde des fichiers userData.db
    file1.save(file1_path)
    file2.save(file2_path)

    response = jsonify({"message": "Fichiers userData.db reçus et enregistrés avec succès !"})
    response.headers.add("Access-Control-Allow-Origin", "*")
    return response, 200


@app.route('/analyze', methods=['GET'])
def validate_db_path(db_path):
    if not os.path.exists(db_path):
        raise FileNotFoundError(f"Database not found: {db_path}")


def analyze_files():
    try:
        file1_db = os.path.join(EXTRACT_FOLDER, "file1_extracted", "userData.db")
        file2_db = os.path.join(EXTRACT_FOLDER, "file2_extracted", "userData.db")

        validate_db_path(file1_db)  # Validation ajoutée
        validate_db_path(file2_db)  # Validation ajoutée
        data1 = read_notes_and_highlights(file1_db)
        data2 = read_notes_and_highlights(file2_db)

        response = jsonify({"file1": data1, "file2": data2})
        response.headers.add("Access-Control-Allow-Origin", "*")
        return response, 200  # ← MANQUAIT ICI

    except FileNotFoundError as e:
        return jsonify({"error": str(e)}), 404
    except Exception as e:
        app.logger.error(f"Analyze error: {str(e)}")
        return jsonify({"error": "Internal server error"}), 500


@app.route('/compare', methods=['GET'])
def compare_data():
    file1_db = os.path.join(EXTRACT_FOLDER, "file1_extracted", "userData.db")
    file2_db = os.path.join(EXTRACT_FOLDER, "file2_extracted", "userData.db")

    data1 = read_notes_and_highlights(file1_db)
    data2 = read_notes_and_highlights(file2_db)

    notes1 = {note[1]: note[2] for note in data1.get("notes", [])}
    notes2 = {note[1]: note[2] for note in data2.get("notes", [])}

    identical_notes = {}
    conflicts_notes = {}
    unique_notes_file1 = {}
    unique_notes_file2 = {}

    for title in set(notes1.keys()).intersection(set(notes2.keys())):
        if notes1[title] == notes2[title]:
            identical_notes[title] = notes1[title]
        else:
            conflicts_notes[title] = {"file1": notes1[title], "file2": notes2[title]}

    for title in set(notes1.keys()).difference(set(notes2.keys())):
        unique_notes_file1[title] = notes1[title]

    for title in set(notes2.keys()).difference(set(notes1.keys())):
        unique_notes_file2[title] = notes2[title]

    highlights1 = {h[1]: h[2] for h in data1.get("highlights", [])}
    highlights2 = {h[1]: h[2] for h in data2.get("highlights", [])}

    identical_highlights = {}
    conflicts_highlights = {}
    unique_highlights_file1 = {}
    unique_highlights_file2 = {}

    for loc in set(highlights1.keys()).intersection(set(highlights2.keys())):
        if highlights1[loc] == highlights2[loc]:
            identical_highlights[loc] = highlights1[loc]
        else:
            conflicts_highlights[loc] = {"file1": highlights1[loc], "file2": highlights2[loc]}

    for loc in set(highlights1.keys()).difference(set(highlights2.keys())):
        unique_highlights_file1[loc] = highlights1[loc]

    for loc in set(highlights2.keys()).difference(set(highights1.keys())):
        unique_highlights_file2[loc] = highlights2[loc]

    result = {
        "notes": {
            "identical": identical_notes,
            "conflicts": conflicts_notes,
            "unique_file1": unique_notes_file1,
            "unique_file2": unique_notes_file2
        },
        "highlights": {
            "identical": identical_highlights,
            "conflicts": conflicts_highlights,
            "unique_file1": unique_highlights_file1,
            "unique_file2": unique_highlights_file2
        }
    }

    response = jsonify(result)
    response.headers.add("Access-Control-Allow-Origin", "*")
    return response, 200


def merge_tags_and_tagmap(merged_db_path, file1_db, file2_db, note_mapping, location_id_map, item_id_map):
    """
    Fusionne Tags et TagMap de façon idempotente et rapide.
    """
    print("\n[FUSION TAGS ET TAGMAP - IDÉMPOTENTE]")

    try:
        with sqlite3.connect(merged_db_path, timeout=30) as conn:
            cursor = conn.cursor()
            conn.execute("PRAGMA busy_timeout = 5000")

            cursor.execute("""
                CREATE TABLE IF NOT EXISTS MergeMapping_Tag (
                    SourceDb TEXT,
                    OldTagId INTEGER,
                    NewTagId INTEGER,
                    PRIMARY KEY (SourceDb, OldTagId)
                )
            """)
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS MergeMapping_TagMap (
                    SourceDb TEXT,
                    OldTagMapId INTEGER,
                    NewTagMapId INTEGER,
                    PRIMARY KEY (SourceDb, OldTagMapId)
                )
            """)
            conn.commit()

            # Fusion des Tags
            cursor.execute("SELECT COALESCE(MAX(TagId), 0) FROM Tag")
            max_tag_id = cursor.fetchone()[0]
            tag_id_map = {}

            for db_path in [file1_db, file2_db]:
                source_key = get_source_key(db_path)
                with sqlite3.connect(db_path, timeout=5) as src_conn:
                    src_cursor = src_conn.cursor()
                    src_cursor.execute("SELECT TagId, Type, Name FROM Tag")
                    all_tags = src_cursor.fetchall()
                    print(f"🏷️ Tags dans {os.path.basename(db_path)}: {len(all_tags)} total")
                    for t in all_tags:
                        print(f"   TagId={t[0]}, Type={t[1]}, Name='{t[2]}'")

                    # Insérer TOUS les Tags immédiatement, surtout Type=2 (playlists)
                    for tag_id, tag_type, tag_name in all_tags:
                        cursor.execute("SELECT NewTagId FROM MergeMapping_Tag WHERE SourceDb = ? AND OldTagId = ?",
                                       (source_key, tag_id))
                        res = cursor.fetchone()
                        if res:
                            tag_id_map[(source_key, tag_id)] = res[0]
                            continue
                        cursor.execute("SELECT TagId FROM Tag WHERE Type = ? AND Name = ?", (tag_type, tag_name))
                        existing = cursor.fetchone()
                        if existing:
                            new_tag_id = existing[0]
                        else:
                            max_tag_id += 1
                            new_tag_id = max_tag_id
                            cursor.execute("INSERT INTO Tag (TagId, Type, Name) VALUES (?, ?, ?)",
                                           (new_tag_id, tag_type, tag_name))
                            print(f"✅ Tag inséré: Type={tag_type}, Name='{tag_name}', NewId={new_tag_id}")
                        tag_id_map[(source_key, tag_id)] = new_tag_id
                        cursor.execute("INSERT INTO MergeMapping_Tag (SourceDb, OldTagId, NewTagId) VALUES (?, ?, ?)",
                                       (source_key, tag_id, new_tag_id))

            # Fusion des TagMap
            cursor.execute("SELECT COALESCE(MAX(TagMapId), 0) FROM TagMap")
            max_tagmap_id = cursor.fetchone()[0]
            tagmap_id_map = {}

            for db_path in [file1_db, file2_db]:
                source_key = get_source_key(db_path)  # ✅ CORRECTION: source_key redéfini
                with sqlite3.connect(db_path, timeout=5) as src_conn:
                    src_cursor = src_conn.cursor()
                    src_cursor.execute("SELECT TagMapId, PlaylistItemId, LocationId, NoteId, TagId, Position FROM TagMap")
                    rows = src_cursor.fetchall()

                    for old_tagmap_id, playlist_item_id, location_id, note_id, old_tag_id, position in rows:
                        new_tag_id = tag_id_map.get((source_key, old_tag_id))  # ✅ Maintenant cohérent
                        if new_tag_id is None:
                            continue

                        new_note_id = note_mapping.get((source_key, note_id)) if note_id else None
                        new_location_id = location_id_map.get((source_key, location_id)) if location_id else None
                        new_playlist_item_id = item_id_map.get((source_key, playlist_item_id)) if playlist_item_id else None

                        non_null_refs = sum(x is not None for x in [new_note_id, new_location_id, new_playlist_item_id])
                        if non_null_refs != 1:
                            if playlist_item_id is not None and new_playlist_item_id is None:
                                print(
                                    f"⚠️ TagMap ignoré: playlist_item_id={playlist_item_id} non trouvé dans item_id_map (source_key={source_key})")
                                print(f"   Clés item_id_map disponibles (3 premiers): {list(item_id_map.keys())[:3]}")
                            continue

                        # Vérification de doublon exact
                        cursor.execute("""
                            SELECT TagMapId FROM TagMap
                            WHERE TagId = ?
                            AND IFNULL(PlaylistItemId, -1) = IFNULL(?, -1)
                            AND IFNULL(LocationId, -1) = IFNULL(?, -1)
                            AND IFNULL(NoteId, -1) = IFNULL(?, -1)
                            AND Position = ?
                        """, (new_tag_id, new_playlist_item_id, new_location_id, new_note_id, position))
                        if cursor.fetchone():
                            continue

                        # Vérification spéciale sur (TagId, LocationId)
                        if new_location_id is not None:
                            cursor.execute("""
                                SELECT TagMapId FROM TagMap
                                WHERE TagId = ? AND LocationId = ?
                            """, (new_tag_id, new_location_id))
                            existing = cursor.fetchone()
                            if existing:
                                tagmap_id_map[(source_key, old_tagmap_id)] = existing[0]  # ✅ existing existe ici
                                continue

                        # Gestion de conflit sur (TagId, Position)
                        tentative = position
                        while True:
                            cursor.execute("SELECT 1 FROM TagMap WHERE TagId = ? AND Position = ?", (new_tag_id, tentative))
                            if not cursor.fetchone():
                                break
                            tentative += 1

                        max_tagmap_id += 1
                        new_tagmap_id = max_tagmap_id

                        try:
                            cursor.execute("""
                                                        INSERT INTO TagMap (TagMapId, PlaylistItemId, LocationId, NoteId, TagId, Position)
                                                        VALUES (?, ?, ?, ?, ?, ?)
                                                    """, (
                            new_tagmap_id, new_playlist_item_id, new_location_id, new_note_id, new_tag_id, tentative))
                        except sqlite3.IntegrityError:
                            print(f"⚠️ TagMap conflit ignoré: TagId={new_tag_id}, NoteId={new_note_id}")
                            continue

                        cursor.execute("""
                            INSERT INTO MergeMapping_TagMap (SourceDb, OldTagMapId, NewTagMapId)
                            VALUES (?, ?, ?)
                        """, (source_key, old_tagmap_id, new_tagmap_id))

                        tagmap_id_map[(source_key, old_tagmap_id)] = new_tagmap_id  # ✅ CORRECTION: utiliser new_tagmap_id

            conn.commit()
        print("Fusion des Tags et TagMap terminée (idempotente).")
        return tag_id_map, tagmap_id_map
    except Exception as e:
        import traceback
        print(f"❌ ERREUR CRITIQUE merge_tags_and_tagmap: {type(e).__name__}: {e}")
        print(f"❌ TRACEBACK COMPLET:")
        traceback.print_exc()
        raise


def merge_playlist_items(merged_db_path, file1_db, file2_db, im_mapping=None):
    """
    Fusionne PlaylistItem de façon idempotente.
    """
    print("\n[FUSION PLAYLISTITEMS - IDÉMPOTENTE - DÉBUT]")
    print(f"🔴 DEBUG: merge_playlist_items appelée avec {merged_db_path}")

    mapping = {}
    try:
        # Correction: Utilisation de 'with' pour la connexion principale
        with sqlite3.connect(merged_db_path, timeout=30) as conn:
            print(f"🔴 DEBUG: Connexion DB réussie")
            conn.execute("PRAGMA busy_timeout = 10000")  # Ajout de busy_timeout pour la robustesse
            cursor = conn.cursor()

            cursor.execute("""
                CREATE TABLE IF NOT EXISTS MergeMapping_PlaylistItem (
                    SourceDb TEXT,
                    OldItemId INTEGER,
                    NewItemId INTEGER,
                    PRIMARY KEY (SourceDb, OldItemId)
                )
            """)
            conn.commit()

            cursor.execute("SELECT name FROM sqlite_master WHERE type='table' AND name='PlaylistItem'")
            if not cursor.fetchone():
                print("[ERREUR] La table PlaylistItem n'existe pas dans la DB fusionnée.")
                return {}

            def safe_text(val):
                return val if val is not None else ""

            def safe_number(val):
                return val if val is not None else 0

            def generate_full_key(label, start_trim, end_trim, accuracy, end_action, thumbnail_path):
                normalized = f"{label}|{start_trim}|{end_trim}|{accuracy}|{end_action}|{thumbnail_path}"
                return hashlib.sha256(normalized.encode("utf-8")).hexdigest()

            def read_playlist_items(db_path):
                source_key = get_source_key(db_path)
                with sqlite3.connect(db_path, timeout=5) as src_conn:
                    cur_source = src_conn.cursor()
                    cur_source.execute("""
                        SELECT PlaylistItemId, Label, StartTrimOffsetTicks, EndTrimOffsetTicks, Accuracy, EndAction, ThumbnailFilePath
                        FROM PlaylistItem
                    """)
                    return [(source_key,) + row for row in cur_source.fetchall()]

            all_items = read_playlist_items(file1_db) + read_playlist_items(file2_db)
            total_items = len(all_items)  # ⬅️ CORRECTION ICI - variable ajoutée
            print(f"Total playlist items lus : {total_items}")
            print(f"🔴 File1 items: {len(read_playlist_items(file1_db))}")  # ⬅️ DEBUG AJOUTÉ
            print(f"🔴 File2 items: {len(read_playlist_items(file2_db))}")  # ⬅️ DEBUG AJOUTÉ

            try:
                for i, item in enumerate(all_items):
                    db_source = item[0]
                    old_id, label, start_trim, end_trim, accuracy, end_action, thumb_path = item[1:]

                    norm_label = safe_text(label)
                    norm_start = safe_number(start_trim)
                    norm_end = safe_number(end_trim)
                    norm_thumb = safe_text(thumb_path)

                    key = generate_full_key(norm_label, norm_start, norm_end, accuracy, end_action, norm_thumb)

                    cursor.execute(
                        "SELECT NewItemId FROM MergeMapping_PlaylistItem WHERE SourceDb = ? AND OldItemId = ?",
                        (db_source, old_id))
                    res = cursor.fetchone()
                    if res:
                        new_id = res[0]
                        mapping[(db_source, old_id)] = new_id
                        continue

                    # ⬇️⬇️⬇️ TOUJOURS INSÉRER, PAS DE DÉDUPLICATION ⬇️⬇️⬇️
                    try:
                        cursor.execute("""
                            INSERT INTO PlaylistItem
                            (Label, StartTrimOffsetTicks, EndTrimOffsetTicks, Accuracy, EndAction, ThumbnailFilePath)
                            VALUES (?, ?, ?, ?, ?, ?)
                        """, (label, start_trim, end_trim, accuracy, end_action, thumb_path))
                        new_id = cursor.lastrowid
                        if i % 50 == 0:  # Tous les 50 items
                            print(f"🔴 PlaylistItems traités: {i}/{total_items}")  # ⬅️ MAINTENANT total_items existe
                    except sqlite3.IntegrityError as e:
                        print(f"🔴 ERREUR CRITIQUE insertion PlaylistItem OldID {old_id}: {e}")
                        print(f"🔴 DONNÉES: label='{label}', thumb='{thumb_path}'")
                        continue

                    cursor.execute("""
                        INSERT INTO MergeMapping_PlaylistItem (SourceDb, OldItemId, NewItemId)
                        VALUES (?, ?, ?)
                    """, (db_source, old_id, new_id))
                    mapping[(db_source, old_id)] = new_id

            except Exception as e:
                print(f"🔴 ERREUR CRITIQUE: La boucle entière a crashé: {e}")
                import traceback
                traceback.print_exc()
                return mapping

            print("\n=== DEBUG CRITIQUE - ÉTAT DES LIAISONS APRÈS INSERTION ===")

            # 1. Compter les PlaylistItem et leurs liaisons
            cursor.execute("""
                            SELECT COUNT(*) as total_items,
                                   COUNT(DISTINCT pim.PlaylistItemId) as items_avec_media,
                                   COUNT(DISTINCT pilm.PlaylistItemId) as items_avec_location
                            FROM PlaylistItem pi
                            LEFT JOIN PlaylistItemIndependentMediaMap pim ON pi.PlaylistItemId = pim.PlaylistItemId
                            LEFT JOIN PlaylistItemLocationMap pilm ON pi.PlaylistItemId = pilm.PlaylistItemId
                        """)
            stats = cursor.fetchone()
            print(f"🔴 STATS CRITIQUES:")
            print(f"🔴   Total PlaylistItem: {stats[0]}")
            print(f"🔴   Avec média (IndependentMedia): {stats[1]}")
            print(f"🔴   Avec location: {stats[2]}")
            print(f"🔴   Sans aucune liaison: {stats[0] - max(stats[1], stats[2])}")

            # 2. Vérifier quelques éléments spécifiques
            cursor.execute("""
                            SELECT pi.PlaylistItemId, pi.Label, 
                                   pim.IndependentMediaId IS NOT NULL as has_media,
                                   pilm.LocationId IS NOT NULL as has_location
                            FROM PlaylistItem pi
                            LEFT JOIN PlaylistItemIndependentMediaMap pim ON pi.PlaylistItemId = pim.PlaylistItemId
                            LEFT JOIN PlaylistItemLocationMap pilm ON pi.PlaylistItemId = pilm.PlaylistItemId
                            ORDER BY pi.PlaylistItemId
                            LIMIT 10
                        """)
            sample = cursor.fetchall()
            print(f"🔴 EXEMPLES (premiers 10):")
            for item in sample:
                print(f"🔴   ID:{item[0]} '{item[1][:30] if item[1] else ''}...' media:{item[2]} location:{item[3]}")

            # DEBUG APRÈS LA BOUCLE
            cursor.execute("SELECT COUNT(*) FROM PlaylistItem")
            final_count = cursor.fetchone()[0]
            print(f"🔴 DEBUG: Nombre FINAL de PlaylistItem dans la base = {final_count}")

            # Vérifier les thumbnails problématiques
            cursor.execute("""
                SELECT pi.PlaylistItemId, pi.ThumbnailFilePath 
                FROM PlaylistItem pi 
                WHERE pi.ThumbnailFilePath IS NOT NULL 
                AND pi.ThumbnailFilePath != ''
                AND NOT EXISTS (
                    SELECT 1 FROM IndependentMedia im WHERE im.FilePath = pi.ThumbnailFilePath
                )
            """)
            problematic_thumbnails = cursor.fetchall()
            if problematic_thumbnails:
                print(f"🔴 PROBLÈME: {len(problematic_thumbnails)} thumbnails sans média correspondant")
                for item_id, thumb_path in problematic_thumbnails[:3]:
                    print(f"   - PlaylistItem {item_id}: {thumb_path}")

            # ⬇️⬇️⬇️ AJOUTEZ ICI LE NOUVEAU CODE DE DEBUG ⬇️⬇️⬇️
            print("\n=== DEBUG CRITIQUE - ÉTAT DES LIAISONS ===")
            cursor.execute("""
                    SELECT COUNT(*) as total_items,
                           COUNT(DISTINCT pim.PlaylistItemId) as items_avec_media,
                           COUNT(DISTINCT pilm.PlaylistItemId) as items_avec_location
                    FROM PlaylistItem pi
                    LEFT JOIN PlaylistItemIndependentMediaMap pim ON pi.PlaylistItemId = pim.PlaylistItemId
                    LEFT JOIN PlaylistItemLocationMap pilm ON pi.PlaylistItemId = pilm.PlaylistItemId
                """)
            stats = cursor.fetchone()
            print(f"🔴 STATS CRITIQUES DANS merge_playlist_items:")
            print(f"🔴   Total PlaylistItem: {stats[0]}")
            print(f"🔴   Avec média: {stats[1]}")
            print(f"🔴   Avec location: {stats[2]}")

            # Vérifier quelques éléments spécifiques
            cursor.execute("""
                    SELECT pi.PlaylistItemId, pi.Label, 
                           pim.IndependentMediaId IS NOT NULL as has_media,
                           pilm.LocationId IS NOT NULL as has_location
                    FROM PlaylistItem pi
                    LEFT JOIN PlaylistItemIndependentMediaMap pim ON pi.PlaylistItemId = pim.PlaylistItemId
                    LEFT JOIN PlaylistItemLocationMap pilm ON pi.PlaylistItemId = pilm.PlaylistItemId
                    ORDER BY pi.PlaylistItemId
                    LIMIT 10
                """)
            sample = cursor.fetchall()
            print(f"🔴 EXEMPLES (premiers 10):")
            for item in sample:
                print(f"🔴   ID:{item[0]} '{item[1][:30]}...' media:{item[2]} location:{item[3]}")

            print("🔴 DEBUG: Avant commit")
            conn.commit()
            print("🔴 DEBUG: Après commit")
            print("🔴 DEBUG: Avant sortie du with")

            print(f"Total PlaylistItems mappés: {len(mapping)}")

        seen = {}
        for (src, old_id), new_id in mapping.items():
            if new_id in seen:
                print(f"   ⚠️ CONFLIT: {seen[new_id]} et {old_id} → même NewID {new_id}")
            else:
                seen[new_id] = old_id

        print(f"✅ Total items uniques: {len(seen)}")
        print(f"🔴 DEBUG: merge_playlist_items TERMINÉE - mapping size: {len(mapping)}")
        return mapping

    except Exception as e:
        print(f"❌ Erreur critique dans merge_playlist_items: {e}")
        import traceback
        traceback.print_exc()
        raise


def merge_playlist_item_accuracy(merged_db_path, file1_db, file2_db):
    print("\n[FUSION PLAYLISTITEMACCURACY]")

    # Correction: Utilisation de 'with' pour la connexion principale
    try:
        with sqlite3.connect(merged_db_path, timeout=30) as conn: # Ajout de timeout pour la robustesse
            cursor = conn.cursor()
            conn.execute("PRAGMA busy_timeout = 5000") # Ajout de busy_timeout pour les requêtes

            cursor.execute("SELECT COALESCE(MAX(PlaylistItemAccuracyId), 0) FROM PlaylistItemAccuracy")
            max_acc_id = cursor.fetchone()[0] or 0
            print(f"ID max initial: {max_acc_id}")

            for db_path in [file1_db, file2_db]:
                try:
                    with sqlite3.connect(db_path, timeout=5) as src_conn: # Ajout de timeout pour la robustesse
                        src_cursor = src_conn.cursor()
                        src_cursor.execute("SELECT PlaylistItemAccuracyId, Description FROM PlaylistItemAccuracy")
                        records = src_cursor.fetchall()
                        print(f"{len(records)} records trouvés dans {os.path.basename(db_path)}")

                        for acc_id, desc in records:
                            cursor.execute("""
                                INSERT OR IGNORE INTO PlaylistItemAccuracy (PlaylistItemAccuracyId, Description)
                                VALUES (?, ?)
                            """, (acc_id, desc))
                            max_acc_id = max(max_acc_id, acc_id)
                except Exception as e:
                    print(f"⚠️ Erreur lors du traitement de {db_path}: {e}")

            conn.commit() # Le commit est maintenant à l'intérieur du bloc 'with conn:'
            print(f"ID max final: {max_acc_id}")
            return max_acc_id
    except Exception as e:
        print(f"❌ Erreur critique dans merge_playlist_item_accuracy: {e}")
        import traceback
        traceback.print_exc()
        raise # Re-lancer l'exception pour que l'erreur soit propagée


def merge_playlist_item_location_map(merged_db_path, file1_db, file2_db, item_id_map, location_id_map):
    print("\n[FUSION PlaylistItemLocationMap - DEBUG]")
    print(f"🔴 item_id_map size: {len(item_id_map)}")
    print(f"🔴 location_id_map size: {len(location_id_map)}")

    try:
        with sqlite3.connect(merged_db_path, timeout=30) as conn:
            cursor = conn.cursor()
            conn.execute("PRAGMA busy_timeout = 5000")

            # cursor.execute("DELETE FROM PlaylistItemLocationMap")
            print("🗑️ Table PlaylistItemLocationMap vidée")

            inserted = 0
            skipped = 0

            # 🔥 Traitement identique pour file1 et file2
            for db_path in (file1_db, file2_db):
                source_key = get_source_key(db_path)

                with sqlite3.connect(db_path, timeout=5) as src:
                    src_cursor = src.cursor()
                    src_cursor.execute("""
                        SELECT PlaylistItemId, LocationId, MajorMultimediaType, BaseDurationTicks
                        FROM PlaylistItemLocationMap
                        ORDER BY PlaylistItemId, LocationId
                    """)
                    rows = src_cursor.fetchall()

                print(f"{len(rows)} lignes trouvées dans {os.path.basename(db_path)}")

                for old_item_id, old_loc_id, mm_type, duration in rows:

                    # 🔥 mapping cohérent
                    new_item_id = item_id_map.get((source_key, old_item_id))
                    new_loc_id  = location_id_map.get((source_key, old_loc_id))

                    if new_item_id is None:
                        print(f"⚠️ PlaylistItemId non mappé ({old_item_id}) dans {source_key}")
                        skipped += 1
                        continue

                    if new_loc_id is None:
                        print(f"⚠️ LocationId non mappé ({old_loc_id}) dans {source_key}")
                        skipped += 1
                        continue

                    try:
                        cursor.execute("""
                            INSERT OR IGNORE INTO PlaylistItemLocationMap
                            (PlaylistItemId, LocationId, MajorMultimediaType, BaseDurationTicks)
                            VALUES (?, ?, ?, ?)
                        """, (new_item_id, new_loc_id, mm_type, duration))
                        inserted += 1

                    except sqlite3.IntegrityError as e:
                        print(f"⚠️ Conflit ignoré: {e}")
                        skipped += 1

            conn.commit()

            print(f"📊 PlaylistItemLocationMap : {inserted} insérés, {skipped} ignorés")

            cursor.execute("SELECT COUNT(*) FROM PlaylistItemLocationMap")
            print(f"🔍 Total final = {cursor.fetchone()[0]}")

    except Exception as e:
        print(f"❌ Erreur critique merge_playlist_item_location_map: {e}")
        traceback.print_exc()
        raise


def cleanup_playlist_item_location_map(conn):
    cursor = conn.cursor()
    cursor.execute("""
        DELETE FROM PlaylistItemLocationMap
        WHERE PlaylistItemId NOT IN (
            SELECT PlaylistItemId FROM PlaylistItem
        )
    """)
    conn.commit()
    print("🧹 Nettoyage post-merge : PlaylistItemLocationMap nettoyée.")


def merge_playlist_item_independent_media_map(merged_db_path, file1_db, file2_db, item_id_map, independent_media_map):
    print("\n[FUSION PlaylistItemIndependentMediaMap - DEBUG COMPLET]")

    try:
        with sqlite3.connect(merged_db_path, timeout=30) as conn:
            cursor = conn.cursor()
            conn.execute("PRAGMA busy_timeout = 5000")

            # ⬇️⬇️⬇️ DEBUG COMPLET DU MAPPING ⬇️⬇️⬇️
            print(f"🔴 DEBUG: independent_media_map a {len(independent_media_map)} entrées")
            print(f"🔴 DEBUG: item_id_map a {len(item_id_map)} entrées")

            # Afficher quelques clés pour voir le format
            print(f"🔴 DEBUG: Format des clés dans independent_media_map:")
            for i, (key, value) in enumerate(list(independent_media_map.items())[:3]):
                print(f"🔴   {i}: {key} → {value}")

            print(f"🔴 DEBUG: Format des clés dans item_id_map:")
            for i, (key, value) in enumerate(list(item_id_map.items())[:3]):
                print(f"🔴   {i}: {key} → {value}")

            inserted = 0
            skipped = 0

            for db_path in (file1_db, file2_db):
                source_key = get_source_key(db_path)
                print(f"🔴 TRAITEMENT DE: {db_path}")

                with sqlite3.connect(db_path, timeout=5) as src_conn:
                    src_cursor = src_conn.cursor()
                    src_cursor.execute("""
                        SELECT PlaylistItemId, IndependentMediaId, DurationTicks
                        FROM PlaylistItemIndependentMediaMap
                        ORDER BY PlaylistItemId, IndependentMediaId
                    """)
                    rows = src_cursor.fetchall()

                print(f"🔴 {len(rows)} liaisons à traiter")

                for old_item_id, old_media_id, duration_ticks in rows:
                    # ⬇️⬇️⬇️ DEBUG DE CHAQUE RECHERCHE ⬇️⬇️⬇️
                    # print(f"🔴 RECHERCHE: PlaylistItemId={old_item_id}, IndependentMediaId={old_media_id}")

                    new_item_id = item_id_map.get((source_key, old_item_id))
                    new_media_id = independent_media_map.get((source_key, old_media_id))

                    # print(f"🔴   → new_item_id: {new_item_id}, new_media_id: {new_media_id}")

                    if new_item_id is None:
                        print(f"🔴   ❌ PlaylistItemId NON TROUVÉ")
                        skipped += 1
                        continue

                    if new_media_id is None:
                        print(f"🔴   ❌ IndependentMediaId NON TROUVÉ")
                        skipped += 1
                        continue

                    try:
                        cursor.execute("""
                            INSERT OR IGNORE INTO PlaylistItemIndependentMediaMap
                            (PlaylistItemId, IndependentMediaId, DurationTicks)
                            VALUES (?, ?, ?)
                        """, (new_item_id, new_media_id, duration_ticks))
                        inserted += 1
                        # print(f"🔴   ✅ INSERTION RÉUSSIE")
                    except sqlite3.IntegrityError as e:
                        print(f"🔴   ❌ ERREUR: {e}")
                        skipped += 1

            print(f"🔴 RAPPORT FINAL: {inserted} insérés, {skipped} ignorés")
            conn.commit()

    except Exception as e:
        print(f"❌ Erreur: {e}")
        traceback.print_exc()
        raise


def merge_playlist_item_marker(merged_db_path, file1_db, file2_db, item_id_map):
    """
    Fusionne la table PlaylistItemMarker de façon idempotente.
    Retourne marker_id_map.
    """
    print("\n[FUSION PLAYLISTITEMMARKER]")

    marker_id_map = {}
    try:
        # Correction: Utilisation de 'with' pour la connexion principale
        with sqlite3.connect(merged_db_path, timeout=30) as conn: # Ajout de timeout
            cursor = conn.cursor()
            conn.execute("PRAGMA busy_timeout = 5000") # Ajout de busy_timeout

            cursor.execute("""
                CREATE TABLE IF NOT EXISTS MergeMapping_PlaylistItemMarker (
                    SourceDb TEXT,
                    OldMarkerId INTEGER,
                    NewMarkerId INTEGER,
                    PRIMARY KEY (SourceDb, OldMarkerId)
                )
            """)
            # Correction: Déplacé le commit ici pour la création de table, les autres commits seront à la fin.
            conn.commit()

            cursor.execute("SELECT COALESCE(MAX(PlaylistItemMarkerId), 0) FROM PlaylistItemMarker")
            max_marker_id = cursor.fetchone()[0] or 0
            print(f"ID max initial: {max_marker_id}")

            for db_path in [file1_db, file2_db]:
                source_key = get_source_key(db_path)
                with sqlite3.connect(db_path, timeout=5) as src_conn: # Ajout de timeout
                    src_cursor = src_conn.cursor()
                    src_cursor.execute("""
                        SELECT PlaylistItemMarkerId, PlaylistItemId, Label, StartTimeTicks, DurationTicks, EndTransitionDurationTicks
                        FROM PlaylistItemMarker
                    """)
                    markers = src_cursor.fetchall()
                    print(f"{len(markers)} markers trouvés dans {os.path.basename(db_path)}")

                    for old_marker_id, old_item_id, label, start_time, duration, end_transition in markers:
                        new_item_id = item_id_map.get((source_key, old_item_id))
                        if not new_item_id:
                            print(f"    > ID item introuvable pour marker {old_marker_id} — ignoré")
                            continue

                        # Utiliser la version normalisée aussi ici
                        cursor.execute("""
                            SELECT NewMarkerId FROM MergeMapping_PlaylistItemMarker
                            WHERE SourceDb = ? AND OldMarkerId = ?
                        """, (source_key, old_marker_id))
                        res = cursor.fetchone()
                        if res:
                            marker_id_map[(source_key, old_marker_id)] = res[0]
                            continue

                        max_marker_id += 1
                        new_row = (max_marker_id, new_item_id, label, start_time, duration, end_transition)

                        try:
                            cursor.execute("""
                                INSERT INTO PlaylistItemMarker
                                VALUES (?, ?, ?, ?, ?, ?)
                            """, new_row)
                            marker_id_map[(source_key, old_marker_id)] = max_marker_id
                            cursor.execute("""
                                INSERT INTO MergeMapping_PlaylistItemMarker (SourceDb, OldMarkerId, NewMarkerId)
                                VALUES (?, ?, ?)
                            """, (source_key, old_marker_id, max_marker_id))
                            # Correction: Supprimé conn.commit() d'ici pour améliorer les performances.
                            # Le commit sera fait une seule fois à la fin du bloc 'with conn:'.
                        except sqlite3.IntegrityError as e:
                            print(f"🚫 Erreur insertion PlaylistItemMarker pour OldMarkerId {old_marker_id}: {e}")

            conn.commit() # Correction: Commit unique après toutes les insertions pour de meilleures performances.
            print(f"ID max final: {max_marker_id}")
            print(f"Total markers mappés: {len(marker_id_map)}")
            return marker_id_map
    except Exception as e:
        print(f"❌ Erreur critique dans merge_playlist_item_marker: {e}")
        import traceback
        traceback.print_exc()
        raise # Re-lancer l'exception pour que l'erreur soit propagée


def merge_marker_maps(merged_db_path, file1_db, file2_db, marker_id_map):
    """
    Fusionne les tables de mapping liées aux markers, y compris PlaylistItemMarkerBibleVerseMap
    et PlaylistItemMarkerParagraphMap.
    """
    print("\n[FUSION MARKER MAPS]")

    try:
        # Correction: Utilisation de 'with' pour la connexion principale
        with sqlite3.connect(merged_db_path, timeout=30) as conn: # Ajout de timeout
            cursor = conn.cursor()
            conn.execute("PRAGMA busy_timeout = 5000") # Ajout de busy_timeout

            for map_type in ['BibleVerse', 'Paragraph']:
                table_name = f'PlaylistItemMarker{map_type}Map'
                cursor.execute(f"SELECT name FROM sqlite_master WHERE type='table' AND name='{table_name}'")
                if not cursor.fetchone():
                    print(f"Table {table_name} non trouvée - ignorée")
                    continue
                print(f"\nFusion de {table_name}")

                for db_path in [file1_db, file2_db]:
                    source_key = get_source_key(db_path)
                    with sqlite3.connect(db_path, timeout=5) as src_conn: # Ajout de timeout
                        src_cursor = src_conn.cursor()
                        src_cursor.execute(f"SELECT * FROM {table_name}")
                        rows = src_cursor.fetchall()
                        print(f"{len(rows)} entrées trouvées dans {os.path.basename(db_path)} pour {table_name}")

                        for row in rows:
                            old_marker_id = row[0]
                            new_marker_id = marker_id_map.get((source_key, old_marker_id))
                            if not new_marker_id:
                                continue
                            new_row = (new_marker_id,) + row[1:]
                            placeholders = ",".join(["?"] * len(new_row))
                            try:
                                cursor.execute(f"INSERT OR IGNORE INTO {table_name} VALUES ({placeholders})", new_row)
                            except sqlite3.IntegrityError as e:
                                print(f"Erreur dans {table_name}: {e}")

            conn.commit() # Le commit est maintenant à l'intérieur du bloc 'with conn:'
    except Exception as e:
        print(f"❌ Erreur critique dans merge_marker_maps: {e}")
        import traceback
        traceback.print_exc()
        raise # Re-lancer l'exception pour que l'erreur soit propagée


def check_duplicate_guids_between_sources(file1_db, file2_db):
    """Vérifie s'il y a des GUIDs en commun entre les deux sources"""
    guids_file1 = set()
    guids_file2 = set()

    with sqlite3.connect(file1_db) as conn:
        cursor = conn.cursor()
        cursor.execute("SELECT UserMarkGuid FROM UserMark")
        guids_file1 = {row[0] for row in cursor.fetchall()}

    with sqlite3.connect(file2_db) as conn:
        cursor = conn.cursor()
        cursor.execute("SELECT UserMarkGuid FROM UserMark")
        guids_file2 = {row[0] for row in cursor.fetchall()}

    return guids_file1 & guids_file2


def create_note_mapping(merged_db_path, file1_db, file2_db):
    """Crée un mapping (source_db_path, old_note_id) -> new_note_id en se basant sur les GUID."""
    mapping = {}
    try:
        with sqlite3.connect(merged_db_path, timeout=30) as merged_conn:
            merged_conn.execute("PRAGMA busy_timeout = 10000")
            merged_cursor = merged_conn.cursor()
            merged_cursor.execute("SELECT Guid, NoteId FROM Note")
            merged_guid_map = {guid: note_id for guid, note_id in merged_cursor.fetchall() if guid}

        for db_path in [file1_db, file2_db]:
            source_key = get_source_key(db_path)
            if not os.path.exists(db_path):
                print(f"[WARN] Fichier DB manquant : {db_path}")
                continue

            with sqlite3.connect(db_path) as src_conn:
                src_cursor = src_conn.cursor()
                src_cursor.execute("SELECT NoteId, Guid FROM Note")
                for old_note_id, guid in src_cursor.fetchall():
                    if guid and guid in merged_guid_map:
                        mapping[(source_key, old_note_id)] = merged_guid_map[guid]

    except Exception as e:
        print(f"[ERREUR] create_note_mapping: {str(e)}")

    return mapping or {}


def merge_platform_metadata(merged_db_path, db1_path, db2_path):
    print("🔧 Fusion combinée android_metadata + grdb_migrations")
    locales = set()
    identifiers = set()

    for db_path in [db1_path, db2_path]:
        with sqlite3.connect(db_path) as src:
            cursor = src.cursor()
            try:
                cursor.execute("SELECT locale FROM android_metadata")
                locales.update(row[0] for row in cursor.fetchall())
            except sqlite3.OperationalError:
                print(f"ℹ️ Table android_metadata absente de {db_path}")
            except Exception as e:
                print(f"⚠️ Erreur lecture android_metadata depuis {db_path}: {e}")

            try:
                cursor.execute("SELECT identifier FROM grdb_migrations")
                identifiers.update(row[0] for row in cursor.fetchall())
            except sqlite3.OperationalError:
                print(f"ℹ️ Table grdb_migrations absente de {db_path}")
            except Exception as e:
                print(f"⚠️ Erreur lecture grdb_migrations depuis {db_path}: {e}")

    # Une seule connexion d’écriture pour les deux insertions
    with sqlite3.connect(merged_db_path, timeout=15) as conn:
        cursor = conn.cursor()

        if locales:
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS android_metadata (
                    locale TEXT
                )
            """)
            cursor.execute("DELETE FROM android_metadata")
            for loc in locales:
                print(f"✅ INSERT android_metadata.locale = {loc}")
                cursor.execute("INSERT INTO android_metadata (locale) VALUES (?)", (loc,))

        if identifiers:
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS grdb_migrations (
                    identifier TEXT NOT NULL PRIMARY KEY
                )
            """)
            cursor.execute("DELETE FROM grdb_migrations")
            for ident in sorted(identifiers):
                print(f"✅ INSERT grdb_migrations.identifier = {ident}")
                cursor.execute("INSERT INTO grdb_migrations (identifier) VALUES (?)", (ident,))


@app.route('/merge', methods=['POST'])
def merge_data():
    start_time = time.time()

    # Générer un ID unique pour cette opération de fusion
    unique_merge_id = str(uuid.uuid4())
    print(f"🚀 Début de la fusion pour l'ID unique : {unique_merge_id}")

    # Au tout début du merge
    open(os.path.join(UPLOAD_FOLDER, "merge_in_progress"), "w").close()

    # ─── 0. Initialisation des variables utilisées plus bas ─────────────────────────────
    merged_jwlibrary = None
    max_playlist_id = 0
    max_media_id = 0
    orphaned_deleted = 0
    integrity_result = "ok"
    item_id_map = {}
    marker_id_map = {}
    playlist_id_map = {}

    conn = None  # pour le finally

    try:
        global note_mapping  # Si vous souhaitez utiliser le scope global (optionnel)
        payload = request.get_json()
        conflict_choices_notes = payload.get("conflicts_notes", {})
        conflict_choices_highlights = payload.get("conflicts_highlights", {})
        local_datetime = payload.get("local_datetime")
        print(f"local_datetime reçu du client : {local_datetime}")
        if local_datetime:
            # CORRECTION 27/12/2026 : la page envoie l'heure LOCALE de
            # l'utilisateur ("2026-12-25T18:27") ; JW Library attend le format
            # UTC "...Z". Conversion centralisée dans to_jw_lastmodified().
            # Elle sera réécrite en fin de fusion par finalize_lastmodified()
            # car les triggers recopiés la mettent à jour pendant la fusion.
            merge_date = to_jw_lastmodified(local_datetime)
        else:
            merge_date = get_current_local_iso8601()

        file1_db = os.path.join(EXTRACT_FOLDER, "file1_extracted", "userData.db")
        file2_db = os.path.join(EXTRACT_FOLDER, "file2_extracted", "userData.db")

        # ⬇️⬇️⬇️ METTEZ LE DEBUG ICI - APRÈS la définition des variables ⬇️⬇️⬇️
        print("🔴 VÉRIFICATION STRUCTURE PLAYLIST:")

        for db_path in [file1_db, file2_db]:
            print(f"\n🔴 Analyse de {os.path.basename(db_path)}:")
            with sqlite3.connect(db_path) as conn:
                cursor = conn.cursor()

                # Chercher toutes les tables liées aux playlists
                cursor.execute("SELECT name FROM sqlite_master WHERE type='table' AND name LIKE '%Playlist%'")
                playlist_tables = cursor.fetchall()
                print(f"🔴 Tables Playlist: {playlist_tables}")

                # Compter les PlaylistItem
                cursor.execute("SELECT COUNT(*) FROM PlaylistItem")
                playlist_items = cursor.fetchone()[0]
                print(f"🔴 PlaylistItem: {playlist_items}")

                # Chercher des tables d'organisation
                cursor.execute("SELECT name FROM sqlite_master WHERE type='table' AND name LIKE '%Map%'")
                map_tables = cursor.fetchall()
                print(f"🔴 Tables Map: {map_tables}")

        # Validation fichiers sources
        if not all(os.path.exists(db) for db in [file1_db, file2_db]):
            return jsonify({"error": "Fichiers source manquants"}), 400

        data1 = read_notes_and_highlights(file1_db)
        data2 = read_notes_and_highlights(file2_db)

        highlights_db1 = data1["highlights"]
        highlights_db2 = data2["highlights"]
        merged_highlights_dict = {}
        for h in highlights_db1:
            _, color, loc, style, guid, version = h
            merged_highlights_dict[guid] = (color, loc, style, version)
        for h in highlights_db2:
            _, color2, loc2, style2, guid2, version2 = h
            if guid2 not in merged_highlights_dict:
                merged_highlights_dict[guid2] = (color2, loc2, style2, version2)
            else:
                (color1, loc1, style1, version1) = merged_highlights_dict[guid2]
                if (color1 == color2 and loc1 == loc2 and style1 == style2 and version1 == version2):
                    continue
                else:
                    choice = conflict_choices_highlights.get(guid2, "file1")
                    if choice == "file2":
                        merged_highlights_dict[guid2] = (color2, loc2, style2, version2)

        # === Validation préalable ===
        required_dbs = [
            os.path.join(EXTRACT_FOLDER, "file1_extracted", "userData.db"),
            os.path.join(EXTRACT_FOLDER, "file2_extracted", "userData.db")
        ]
        if not all(os.path.exists(db) for db in required_dbs):
            return jsonify({"error": "Fichiers source manquants"}), 400

        # Création de la DB fusionnée
        merged_db_filename = f"merged_userData_{unique_merge_id}.db"
        merged_db_path = os.path.join(UPLOAD_FOLDER, merged_db_filename)

        if os.path.exists(merged_db_path):
            os.remove(merged_db_path)
        base_db_path = os.path.join(EXTRACT_FOLDER, "file1_extracted", "userData.db")
        create_merged_schema(merged_db_path, base_db_path)

        # juste après create_merged_schema(merged_db_path, base_db_path)
        print("\n→ Debug: listing des tables juste après create_merged_schema")
        with sqlite3.connect(merged_db_path) as dbg_conn:
            dbg_cur = dbg_conn.cursor()
            dbg_cur.execute("SELECT name FROM sqlite_master WHERE type='table'")
            tables = [t[0] for t in dbg_cur.fetchall()]
            print("Tables présentes dans merged_userData.db :", tables)

        try:
            location_id_map = merge_location_from_sources(merged_db_path, *required_dbs)
            print(f"Location ID Map: {len(location_id_map)} entrées")
            if location_id_map:
                sample = list(location_id_map.items())[:3]
                print(f"Échantillon Location: {sample}")
        except Exception as e:
            import traceback
            print(f"❌ Erreur dans merge_location_from_sources : {e}")
            traceback.print_exc()
            raise

        try:
            independent_media_map = merge_independent_media(merged_db_path, file1_db, file2_db)
            print(f"Mapping IndependentMedia: {len(independent_media_map)} entrées")

            # Vérifier si des médias existent dans les sources
            with sqlite3.connect(file1_db) as c1, sqlite3.connect(file2_db) as c2:
                count1 = c1.execute("SELECT COUNT(*) FROM IndependentMedia").fetchone()[0]
                count2 = c2.execute("SELECT COUNT(*) FROM IndependentMedia").fetchone()[0]
                print(f"🔍 IndependentMedia sources: file1={count1}, file2={count2}")
                if (count1 + count2 > 0) and not independent_media_map:
                    raise Exception(
                        "❌ FATAL: independent_media_map vide alors que des médias existent dans les sources !")
            if independent_media_map:
                sample = list(independent_media_map.items())[:3]
                print(f"Échantillon IndependentMedia: {sample}")

            # ⬇️⬇️⬇️ AJOUTEZ EXACTEMENT ICI ⬇️⬇️⬇️
            print(f"\n🔴 URGENT: VÉRIFICATION DU MAPPING IndependentMedia")
            print(f"🔴 Total entries in independent_media_map: {len(independent_media_map)}")

            # Afficher TOUS les IDs de file2 dans le mapping
            file2_ids = []
            for (source, old_id), new_id in independent_media_map.items():
                if "file2" in source:
                    file2_ids.append(old_id)

            print(f"🔴 IDs de file2 dans independent_media_map: {sorted(file2_ids)[:20]}...")  # Affiche les 20 premiers
            print(f"🔴 Total IDs file2 dans le mapping: {len(file2_ids)}")

            # Vérifier quelques IDs manquants spécifiques
            missing_ids = [319, 323, 280, 282, 284]
            print(f"🔴 Vérification IDs manquants:")
            for missing_id in missing_ids:
                found = False
                for (source, old_id), new_id in independent_media_map.items():
                    if old_id == missing_id and "file2" in source:
                        print(f"🔴   {missing_id} → TROUVÉ: {new_id}")
                        found = True
                        break
                if not found:
                    print(f"🔴   {missing_id} → NON TROUVÉ")

            time.sleep(1)  # Pause d'1 seconde

            # ⬇️⬇️⬇️ GARDEZ SEULEMENT CE DEBUG PROPRE ⬇️⬇️⬇️
            print(f"\n🔴 URGENT: Independent Media Map analysis:")
            print(f"🔴   Total entries in independent_media_map: {len(independent_media_map)}")

            # Vérifier le contenu des tables sources AVANT la fusion
            for db_path in [file1_db, file2_db]:
                with sqlite3.connect(db_path) as conn:
                    cursor = conn.cursor()

                    # 1. Compter les IndependentMedia
                    cursor.execute("SELECT COUNT(*) FROM IndependentMedia")
                    im_count = cursor.fetchone()[0]

                    # 2. Compter les PlaylistItemIndependentMediaMap
                    cursor.execute("SELECT COUNT(*) FROM PlaylistItemIndependentMediaMap")
                    pim_count = cursor.fetchone()[0]

                    # 3. Vérifier s'il y a des données
                    cursor.execute("""
                        SELECT COUNT(*) 
                        FROM PlaylistItemIndependentMediaMap pim
                        JOIN IndependentMedia im ON pim.IndependentMediaId = im.IndependentMediaId
                    """)
                    valid_count = cursor.fetchone()[0]

                    print(f"🔴   {os.path.basename(db_path)}:")
                    print(f"🔴     - IndependentMedia: {im_count}")
                    print(f"🔴     - PlaylistItemIndependentMediaMap: {pim_count}")
                    print(f"🔴     - Liaisons valides: {valid_count}")

            # Vérifier quelques mappings
            if independent_media_map:
                print(f"🔴   Échantillon independent_media_map:")
                for (source, old_id), new_id in list(independent_media_map.items())[:5]:
                    print(f"🔴     {source}: {old_id} → {new_id}")
            else:
                print("🔴   CATASTROPHE: independent_media_map est VIDE!")

        except Exception as e:
            import traceback
            print(f"❌ Erreur dans merge_independent_media : {e}")
            traceback.print_exc()
            raise

        common_guids = check_duplicate_guids_between_sources(file1_db, file2_db)
        if common_guids:
            print(f"⚠️ Attention: {len(common_guids)} GUIDs en commun entre les deux sources")
            # Afficher les 5 premiers pour le debug
            for guid in list(common_guids)[:5]:
                print(f"- {guid}")
        else:
            print("✅ Aucun GUID en commun entre les deux sources")

        try:
            usermark_guid_map = merge_usermark_from_sources(merged_db_path, file1_db, file2_db, location_id_map)

        except Exception as e:
            import traceback
            print(f"❌ Erreur dans merge_usermark_from_sources : {e}")
            traceback.print_exc()
            raise

        # Après le bloc try/except de merge_usermark_from_sources
        with sqlite3.connect(merged_db_path) as conn:
            cursor = conn.cursor()
            # Vérifier les doublons potentiels
            cursor.execute("""
                SELECT UserMarkGuid, COUNT(*) as cnt 
                FROM UserMark 
                GROUP BY UserMarkGuid 
                HAVING cnt > 1
            """)
            duplicates = cursor.fetchall()
            if duplicates:
                print("⚠️ Attention: GUIDs dupliqués détectés après fusion:")
                for guid, count in duplicates:
                    print(f"- {guid}: {count} occurrences")
            else:
                print("✅ Aucun GUID dupliqué détecté après fusion")

        # Gestion spécifique de LastModified
        # CORRECTION 27/12/2026 : DELETE+INSERT ne fonctionnerait plus, car le
        # trigger TR_Raise_Error_Before_Insert_LastModified (recopié depuis la
        # base d'origine) interdit les INSERT dans LastModified. On passe donc
        # par un UPDATE (autorisé), au format JW Library "...Z". La valeur sera
        # réécrite en fin de fusion (voir finalize_lastmodified plus bas).
        with sqlite3.connect(merged_db_path, timeout=30) as conn_lm:
            conn_lm.execute("PRAGMA busy_timeout = 5000")
            nb_lm = conn_lm.execute("SELECT COUNT(*) FROM LastModified").fetchone()[0]
            if nb_lm:
                conn_lm.execute(
                    "UPDATE LastModified SET LastModified = ?", (merge_date,))
            else:
                # Table encore vide : la date sera écrite en fin de fusion
                # par finalize_lastmodified() (qui sait contourner les
                # garde-fous le temps d'un INSERT). Inutile d'écrire ici.
                print("ℹ️ LastModified encore vide à ce stade — écriture en fin de fusion.")
            conn_lm.commit()

        try:
            note_mapping = create_note_mapping(merged_db_path, file1_db, file2_db)
            print(f"Note Mapping: {len(note_mapping)} entrées")
        except Exception as e:
            import traceback
            print(f"❌ Erreur dans create_note_mapping : {e}")
            traceback.print_exc()
            raise

        print("\n=== USERMARK VERIFICATION ===")
        print(f"Total UserMarks mappés (GUIDs) : {len(usermark_guid_map)}")
        with sqlite3.connect(merged_db_path) as conn:
            cursor = conn.cursor()
            cursor.execute("SELECT COUNT(*) FROM UserMark")
            total = cursor.fetchone()[0]
            print(f"UserMarks dans la DB: {total}")
            cursor.execute("""
                SELECT ColorIndex, StyleIndex, COUNT(*) 
                FROM UserMark 
                GROUP BY ColorIndex, StyleIndex
            """)
            print("Répartition par couleur/style:")
            for color, style, count in cursor.fetchall():
                print(f"- Couleur {color}, Style {style}: {count} marques")

        print(f"Location IDs mappés: {len(location_id_map)} entrées")
        if location_id_map:
            sample = list(location_id_map.items())[:2]
            print(f"Échantillon Location: {sample}")
        print(f"UserMark GUIDs mappés: {len(usermark_guid_map)} entrées")
        if usermark_guid_map:
            sample = list(usermark_guid_map.items())[:3]
            print(f"Échantillon UserMark: {sample}")

        # ===== Vérification pré-fusion complète =====
        print("\n=== VERIFICATION PRE-FUSION ===")
        print("\n[VÉRIFICATION FICHIERS SOURCES]")
        source_files = [
            os.path.join(EXTRACT_FOLDER, "file1_extracted", "userData.db"),
            os.path.join(EXTRACT_FOLDER, "file2_extracted", "userData.db")
        ]
        for file in source_files:
            print(f"Vérification {file}... ", end="")
            if not os.path.exists(file):
                print("ERREUR: Fichier manquant")
                return jsonify({"error": f"Fichier source manquant: {file}"}), 400
            else:
                print(f"OK ({os.path.getsize(file) / 1024:.1f} KB)")

        print("\n[VÉRIFICATION SCHÉMA]")

        def verify_schema(db_path):
            try:
                conn = sqlite3.connect(db_path)
                cursor = conn.cursor()
                cursor.execute("SELECT name FROM sqlite_master WHERE type='table'")
                tables = [t[0] for t in cursor.fetchall()]
                print(f"Tables dans {os.path.basename(db_path)}: {len(tables)}")
                required_tables = {'Bookmark', 'Location', 'UserMark', 'Note'}
                missing = required_tables - set(tables)
                if missing:
                    print(f"  TABLES MANQUANTES: {missing}")
                conn.close()
                return not bool(missing)
            except Exception as e:
                print(f"  ERREUR: {str(e)}")
                return False
        if not all(verify_schema(db) for db in source_files):
            return jsonify({"error": "Schéma de base de données incompatible"}), 400

        print("\n[VÉRIFICATION BASE DE DESTINATION]")
        print(f"Vérification {merged_db_path}... ", end="")
        try:
            conn = sqlite3.connect(merged_db_path)
            cursor = conn.cursor()
            cursor.execute("SELECT name FROM sqlite_master WHERE type='table'")
            tables = [t[0] for t in cursor.fetchall()]
            print(f"OK ({len(tables)} tables)")
            conn.close()
        except Exception as e:
            print(f"ERREUR: {str(e)}")
            return jsonify({"error": "Base de destination corrompue"}), 500

        print("\n[VÉRIFICATION SYSTÈME]")
        try:
            import psutil
            mem = psutil.virtual_memory()
            print(f"Mémoire disponible: {mem.available / 1024 / 1024:.1f} MB")
            if mem.available < 500 * 1024 * 1024:
                print("ATTENTION: Mémoire insuffisante")
        except ImportError:
            print("psutil non installé - vérification mémoire ignorée")

        print("\n=== PRÊT POUR FUSION ===\n")

        try:
            merge_bookmarks(merged_db_path, file1_db, file2_db, location_id_map)
        except Exception as e:
            import traceback
            print(f"❌ Erreur dans merge_bookmarks : {e}")
            traceback.print_exc()
            raise

        # --- FUSION BLOCKRANGE ---
        print("\n=== DEBUT FUSION BLOCKRANGE ===")
        try:
            if not merge_blockrange_from_two_sources(merged_db_path, file1_db, file2_db):
                print("ÉCHEC Fusion BlockRange")
                return jsonify({"error": "BlockRange merge failed"}), 500
        except Exception as e:
            import traceback
            print(f"❌ Erreur dans merge_blockrange_from_two_sources : {e}")
            traceback.print_exc()
            raise

        # Mapping inverse UserMarkId original → nouveau
        usermark_guid_map = {}
        conn = sqlite3.connect(merged_db_path)
        cursor = conn.cursor()
        cursor.execute("SELECT UserMarkId, UserMarkGuid FROM UserMark")
        for new_id, guid in cursor.fetchall():
            usermark_guid_map[guid] = new_id
        conn.close()

        try:
            note_mapping = merge_notes(
                merged_db_path,
                file1_db,
                file2_db,
                location_id_map,
                usermark_guid_map
            )
        except Exception as e:
            import traceback
            print(f"❌ Erreur dans merge_notes : {e}")
            traceback.print_exc()
            raise

        print("\n🎵 DÉBUT FUSION PLAYLISTS AVEC MAPPING SPÉCIALISÉ")

        # ⬇️⬇️⬇️ AJOUTER ICI ⬇️⬇️⬇️
        print(f"🔴 DEBUG: Independent Media Map analysis:")
        print(f"🔴 DEBUG: Total entries: {len(independent_media_map)}")
        file1_count = sum(1 for (src, _) in independent_media_map.keys() if "file1" in src)
        file2_count = sum(1 for (src, _) in independent_media_map.keys() if "file2" in src)
        print(f"🔴 DEBUG: File1 media: {file1_count}, File2 media: {file2_count}")

        # Afficher quelques médias file1 pour debug
        print(f"🔴 DEBUG: Sample file1 media mappings:")
        for (src, old_id), new_id in list(independent_media_map.items())[:5]:
            if "file1" in src:
                print(f"  {src}: {old_id} → {new_id}")

        print("🔴 DEBUG: IMMÉDIATEMENT AVANT merge_playlist_items")  # ⬅️ AJOUTE ÇA

        # ─── DÉBUT DE LA VRAIE FUSION PLAYLISTS ──────────────────────────────
        # I. FUSION PRINCIPALE (PlaylistItem)

        # Fusion des playlists avec mapping correct
        try:
            # 1. Fusionner TOUS les PlaylistItems
            item_id_map = merge_playlist_items(merged_db_path, file1_db, file2_db)
            print(f"🔴 DEBUG CRITIQUE: item_id_map size = {len(item_id_map)}")

            if item_id_map:
                sample = list(item_id_map.items())[:5]
                print(f"🔴 Échantillon item_id_map: {sample}")
            else:
                print("🔴 CATASTROPHE: item_id_map est VIDE!")

            print(f"✅ PlaylistItems fusionnés: {len(item_id_map)} items")

            if not item_id_map:
                # Vérifier si des PlaylistItems existent dans les sources
                with sqlite3.connect(file1_db) as c1, sqlite3.connect(file2_db) as c2:
                    cnt1 = c1.execute("SELECT COUNT(*) FROM PlaylistItem").fetchone()[0]
                    cnt2 = c2.execute("SELECT COUNT(*) FROM PlaylistItem").fetchone()[0]
                    print(f"⚠️ item_id_map vide ! PlaylistItem sources: file1={cnt1}, file2={cnt2}")
                    if cnt1 + cnt2 > 0:
                        raise Exception(
                            "❌ FATAL: item_id_map vide alors que des PlaylistItems existent dans les sources !")

            print("\n=== DEBUG POST merge_playlist_items ===")
            with sqlite3.connect(merged_db_path) as conn:
                cursor = conn.cursor()
                cursor.execute("SELECT COUNT(*) FROM PlaylistItem")
                total_items = cursor.fetchone()[0]
                print(f"🔴 PlaylistItem dans DB: {total_items}")

                cursor.execute("""
                    SELECT COUNT(DISTINCT PlaylistItemId) 
                    FROM PlaylistItemLocationMap
                """)
                items_with_location = cursor.fetchone()[0]
                print(f"🔴 PlaylistItem avec location: {items_with_location}")

                cursor.execute("""
                    SELECT COUNT(DISTINCT PlaylistItemId) 
                    FROM PlaylistItemIndependentMediaMap
                """)
                items_with_media = cursor.fetchone()[0]
                print(f"🔴 PlaylistItem avec média: {items_with_media}")

        except Exception as e:
            import traceback
            print(f"❌ Erreur dans la fusion des playlists (PlaylistItem) : {e}")
            traceback.print_exc()
            raise  # On lève l'exception car item_id_map est critique

        # II. FUSION DES TABLES DE LIAISON (MAPS) DIRECTES
        # Ordre suggéré pour une lecture logique : médias, locations, puis marqueurs.

        print("\n⚙️ FUSION des TABLES DE LIAISON (MAPS) PlaylistItem...")

        # 2. Liaison PlaylistItem <-> IndependentMedia
        try:
            print("🔴 AVANT PlaylistItemIndependentMediaMap")
            merge_playlist_item_independent_media_map(merged_db_path, file1_db, file2_db, item_id_map,
                                                      independent_media_map)
            print("🔴 APRÈS PlaylistItemIndependentMediaMap")
            print("✅ PlaylistItemIndependentMediaMap fusionnée")
        except Exception as e:
            print(f"❌ ERREUR dans PlaylistItemIndependentMediaMap: {e}")

        # Vérification critique après liaison médias
        with sqlite3.connect(merged_db_path) as conn_verify:
            cur_verify = conn_verify.cursor()
            cur_verify.execute("SELECT COUNT(*) FROM PlaylistItemIndependentMediaMap")
            pim_count = cur_verify.fetchone()[0]
            cur_verify.execute("SELECT COUNT(*) FROM IndependentMedia")
            im_count = cur_verify.fetchone()[0]
            print(f"✅ Vérification: IndependentMedia={im_count}, PlaylistItemIndependentMediaMap={pim_count}")
            if im_count > 0 and pim_count == 0:
                print("❌ PROBLÈME CRITIQUE: IndependentMedia existe mais aucun lien créé !")

        # 3. Liaison PlaylistItem <-> Location
        try:
            print("🔴 AVANT PlaylistItemLocationMap")
            merge_playlist_item_location_map(merged_db_path, file1_db, file2_db, item_id_map, location_id_map)
            print("🔴 APRÈS PlaylistItemLocationMap")
            print("✅ PlaylistItemLocationMap fusionnée")
        except Exception as e:
            print(f"❌ ERREUR dans PlaylistItemLocationMap: {e}")

        # 4. PlaylistItemAccuracy
        try:
            print("🔴 AVANT PlaylistItemAccuracy")
            merge_playlist_item_accuracy(merged_db_path, file1_db, file2_db)
            print("🔴 APRÈS PlaylistItemAccuracy")
            print("✅ PlaylistItemAccuracy fusionnée")
        except Exception as e:
            print(f"❌ ERREUR dans PlaylistItemAccuracy: {e}")

        # 5. PlaylistItemMarker et MarkerMaps
        try:
            print("🔴 AVANT MarkerIdMap")
            marker_id_map = merge_playlist_item_marker(merged_db_path, file1_db, file2_db, item_id_map)
            print("🔴 APRÈS MarkerIdMap")
            print("✅ PlaylistItemMarker fusionnée")
        except Exception as e:
            print(f"❌ ERREUR dans PlaylistItemMarker: {e}")

        try:
            print("🔴 AVANT MarkerMaps")
            merge_marker_maps(merged_db_path, file1_db, file2_db, marker_id_map)
            print("🔴 APRÈS MarkerMaps")
            print("✅ MarkerMaps fusionnées")
        except Exception as e:
            print(f"❌ ERREUR dans MarkerMaps: {e}")

        # III. FUSION DES TAGS (Dépend de Location, Note, et PlaylistItem)
        try:
            tag_id_map, tagmap_id_map = merge_tags_and_tagmap(
                merged_db_path,
                file1_db,
                file2_db,
                note_mapping,
                location_id_map,
                item_id_map
            )
            print(f"Tag ID Map: {len(tag_id_map)} entrées, TagMap ID Map: {len(tagmap_id_map)} entrées")
            if tag_id_map:
                sample = list(tag_id_map.items())[:2]
                print(f"Échantillon Tag: {sample}")

        except Exception as e:
            import traceback
            print("❌ Échec de merge_tags_and_tagmap (mais on continue le merge global) :")
            print(f"Exception capturée : {e}")
            traceback.print_exc()
            tag_id_map, tagmap_id_map = {}, {}

        print(f"\n🔴 DEBUG CRITIQUE - ÉTAT DES TAGMAP POUR PLAYLISTS:")
        with sqlite3.connect(merged_db_path) as conn:
            cursor = conn.cursor()

            # 1. Vérifier les TagMap problématiques
            cursor.execute("""
                SELECT tm.TagMapId, tm.PlaylistItemId, t.Name as playlist_name
                FROM TagMap tm
                JOIN Tag t ON tm.TagId = t.TagId
                WHERE t.Type = 2 
                AND NOT EXISTS (
                    SELECT 1 FROM PlaylistItem pi WHERE pi.PlaylistItemId = tm.PlaylistItemId
                )
                LIMIT 10
            """)
            broken_links = cursor.fetchall()
            print(f"🔴 TagMap avec PlaylistItemId manquant: {len(broken_links)}")
            for tagmap_id, item_id, playlist_name in broken_links:
                print(f"🔴   - TagMap {tagmap_id}: PlaylistItem {item_id} manquant dans '{playlist_name}'")

            # 2. Vérifier les PlaylistItem avec médias indépendants mais sans playlist
            cursor.execute("""
                SELECT pi.PlaylistItemId, pi.Label
                FROM PlaylistItem pi
                WHERE EXISTS (
                    SELECT 1 FROM PlaylistItemIndependentMediaMap WHERE PlaylistItemId = pi.PlaylistItemId
                )
                AND NOT EXISTS (
                    SELECT 1 FROM TagMap tm 
                    JOIN Tag t ON tm.TagId = t.TagId 
                    WHERE tm.PlaylistItemId = pi.PlaylistItemId AND t.Type = 2
                )
                LIMIT 10
            """)
            orphaned_independent = cursor.fetchall()
            print(f"🔴 PlaylistItem avec médias indépendants mais SANS playlist: {len(orphaned_independent)}")
            for item_id, label in orphaned_independent:
                print(f"🔴   - {item_id}: '{label}'")

            # --- Vérification Tag ---
            print("\n=== TAGS VERIFICATION ===")

            try:
                with sqlite3.connect(merged_db_path) as conn:
                    cursor = conn.cursor()
                    cursor.execute("SELECT COUNT(*) FROM Tag")
                    tags_count = cursor.fetchone()[0]
                    cursor.execute("SELECT COUNT(*) FROM TagMap")
                    tagmaps_count = cursor.fetchone()[0]
                    print(f"Tags: {tags_count}")
                    print(f"TagMaps: {tagmaps_count}")
                    cursor.execute("""
                            SELECT COUNT(*) 
                            FROM TagMap 
                            WHERE NoteId NOT IN (SELECT NoteId FROM Note)
                        """)
                    orphaned = cursor.fetchone()[0]
                    print(f"TagMaps orphelins: {orphaned}")

                    print(f"\n🔴 VÉRIFICATION LIENS PLAYLIST-TAG:")

                    # Compter les Tags de type 2 (playlists)
                    cursor.execute("SELECT COUNT(*) FROM Tag WHERE Type = 2")
                    playlists_count = cursor.fetchone()[0]
                    print(f"🔴 Tags de type 2 (playlists): {playlists_count}")

                    # Compter les TagMap liant Tags et PlaylistItem
                    cursor.execute("""
                                SELECT COUNT(*) 
                                FROM TagMap tm 
                                JOIN Tag t ON tm.TagId = t.TagId 
                                WHERE t.Type = 2 AND tm.PlaylistItemId IS NOT NULL
                            """)
                    playlist_links = cursor.fetchone()[0]
                    print(f"🔴 Liens PlaylistItem → Playlist: {playlist_links}")

                    # Afficher quelques playlists
                    cursor.execute("""
                                SELECT t.TagId, t.Name, COUNT(tm.PlaylistItemId) as items
                                FROM Tag t 
                                LEFT JOIN TagMap tm ON t.TagId = tm.TagId AND tm.PlaylistItemId IS NOT NULL
                                WHERE t.Type = 2
                                GROUP BY t.TagId, t.Name
                                LIMIT 5
                            """)
                    playlists = cursor.fetchall()
                    print(f"🔴 Exemples de playlists:")
                    for tag_id, name, item_count in playlists:
                        print(f"🔴   - '{name}' (ID:{tag_id}): {item_count} éléments")

                    # Vérifier si les PlaylistItem ont des liens
                    cursor.execute("""
                                SELECT COUNT(DISTINCT pi.PlaylistItemId)
                                FROM PlaylistItem pi
                                WHERE EXISTS (
                                    SELECT 1 FROM TagMap tm 
                                    JOIN Tag t ON tm.TagId = t.TagId 
                                    WHERE tm.PlaylistItemId = pi.PlaylistItemId AND t.Type = 2
                                )
                            """)
                    items_in_playlists = cursor.fetchone()[0]
                    cursor.execute("SELECT COUNT(*) FROM PlaylistItem")
                    total_items = cursor.fetchone()[0]
                    print(f"🔴 PlaylistItem dans des playlists: {items_in_playlists}/{total_items}")

            except Exception as e:
                print(f"❌ ERREUR dans la vérification des tags : {e}")
                import traceback
                traceback.print_exc()
                return jsonify({"error": "Erreur lors de la vérification des tags"}), 500

        # IV. FIN DE LA SECTION PLAYLIST

        # 8. Mise à jour des variables de fin
        playlist_item_total = len(item_id_map)
        max_playlist_id = 0  # Plus de table Playlist
        max_media_id = 0
        orphaned_deleted = 0
        integrity_result = "ok"

        print(f"✅ Playlists fusionnées: {playlist_item_total} items")

        conn = sqlite3.connect(merged_db_path)
        cursor = conn.cursor()

        print(f"--> PlaylistItem fusionnés : {len(item_id_map)} items")

        conn.close()

        print("\n🎵 FUSION PLAYLISTS TERMINÉE")

        print("\n🔍 DIAGNOSTIC URGENT - POURQUOI C'EST VIDE ?")

        with sqlite3.connect(merged_db_path) as conn:
            cursor = conn.cursor()

            # 1. Comptage CRITIQUE
            cursor.execute("SELECT COUNT(*) FROM IndependentMedia")
            media_count = cursor.fetchone()[0]
            print(f"📊 IndependentMedia count: {media_count}")  # Doit être > 0 !

            cursor.execute("SELECT COUNT(*) FROM PlaylistItemIndependentMediaMap")
            map_count = cursor.fetchone()[0]
            print(f"📊 PlaylistItemIndependentMediaMap count: {map_count}")

            # 2. ÉCHANTILLONS RÉELS des mappings
            print("\n🔍 ÉCHANTILLONS DES MAPPINGS (ça va faire mal):")
            cursor.execute("""
                SELECT pim.PlaylistItemId, pim.IndependentMediaId, 
                       im.FilePath, im.IndependentMediaId IS NULL as media_missing
                FROM PlaylistItemIndependentMediaMap pim
                LEFT JOIN IndependentMedia im ON pim.IndependentMediaId = im.IndependentMediaId
                LIMIT 10
            """)

            samples = cursor.fetchall()
            broken_count = 0
            for item_id, media_id, file_path, media_missing in samples:
                if media_missing or not file_path:
                    broken_count += 1
                    status = "❌ POINTE VERS LE VIDE"
                else:
                    status = f"✅ {file_path}"
                print(f"   PlaylistItem {item_id} → IndependentMedia {media_id} : {status}")

            print(f"💥 Mappings cassés: {broken_count}/10")

            # 3. VÉRIFICATION DES THUMBNAILS
            print("\n🖼️ THUMBNAILS (problèmes FOREIGN KEY):")
            cursor.execute("""
                SELECT pi.PlaylistItemId, pi.ThumbnailFilePath 
                FROM PlaylistItem pi
                WHERE pi.ThumbnailFilePath IS NOT NULL 
                AND pi.ThumbnailFilePath != ''
                LIMIT 5
            """)

            thumbnails = cursor.fetchall()
            for item_id, thumb_path in thumbnails:
                print(f"   PlaylistItem {item_id}: {thumb_path}")

        # CONCLUSION
        print(f"\n🎯 DIAGNOSTIC: ")
        if media_count == 0:
            print("❌ CATASTROPHE: IndependentMedia est VIDE!")
            print("   → La fonction merge_independent_media() a échoué ou n'a pas été appelée")
        elif broken_count > 0:
            print("❌ PROBLEME: Les mappings pointent vers des médias manquants")
            print("   → Problème de déduplication trop agressive")
        else:
            print("✅ La structure est bonne, le problème est ailleurs")

        # ─── Avant merge_other_tables ────────────────────────────────────────────
        tables_to_check = [
            'PlaylistItem',
            'IndependentMedia',
            'PlaylistItemLocationMap',
            'PlaylistItemIndependentMediaMap'
        ]
        print("\n--- COMPTES AVANT merge_other_tables ---")
        with sqlite3.connect(merged_db_path) as dbg_conn:
            dbg_cur = dbg_conn.cursor()
            for tbl in tables_to_check:
                dbg_cur.execute(f"SELECT COUNT(*) FROM {tbl}")
                cnt_merged = dbg_cur.fetchone()[0]

                dbg_cur.execute(f"ATTACH DATABASE ? AS src1", (file1_db,))
                dbg_cur.execute(f"SELECT COUNT(*) FROM src1.{tbl}")
                cnt1 = dbg_cur.fetchone()[0]
                dbg_cur.execute("DETACH DATABASE src1")

                dbg_cur.execute(f"ATTACH DATABASE ? AS src2", (file2_db,))
                dbg_cur.execute(f"SELECT COUNT(*) FROM src2.{tbl}")
                cnt2 = dbg_cur.fetchone()[0]
                dbg_cur.execute("DETACH DATABASE src2")

                print(f"[AVANT ] {tbl}: merged={cnt_merged}, file1={cnt1}, file2={cnt2}")

        # Fermer toutes les connexions avant les appels suivants
        try:
            merge_other_tables(
                merged_db_path,
                file1_db,
                file2_db,
                exclude_tables=[
                    'Note', 'UserMark', 'Location', 'BlockRange',
                    'LastModified', 'Tag', 'TagMap', 'PlaylistItem',
                    'InputField', 'Bookmark', 'android_metadata', 'grdb_migrations',
                    'IndependentMedia', 'PlaylistItemLocationMap',
                    'PlaylistItemIndependentMediaMap', 'PlaylistItemMarker',
                    'PlaylistItemMarkerBibleVerseMap', 'PlaylistItemMarkerParagraphMap',
                    'PlaylistItemAccuracy'
                ]
            )
        except Exception as e:
            import traceback
            print(f"❌ Erreur dans merge_other_tables : {e}")
            traceback.print_exc()
            raise

        merge_platform_metadata(merged_db_path, file1_db, file2_db)

        # ─── Après merge_other_tables ───────────────────────────────────────────
        print("\n--- COMPTES APRÈS merge_other_tables ---")
        with sqlite3.connect(merged_db_path) as dbg_conn:
            dbg_cur = dbg_conn.cursor()
            for tbl in tables_to_check:
                dbg_cur.execute(f"SELECT COUNT(*) FROM {tbl}")
                cnt_merged = dbg_cur.fetchone()[0]

                dbg_cur.execute(f"ATTACH DATABASE ? AS src1", (file1_db,))
                dbg_cur.execute(f"SELECT COUNT(*) FROM src1.{tbl}")
                cnt1 = dbg_cur.fetchone()[0]
                dbg_cur.execute("DETACH DATABASE src1")

                dbg_cur.execute(f"ATTACH DATABASE ? AS src2", (file2_db,))
                dbg_cur.execute(f"SELECT COUNT(*) FROM src2.{tbl}")
                cnt2 = dbg_cur.fetchone()[0]
                dbg_cur.execute("DETACH DATABASE src2")

                print(f"[APRÈS] {tbl}: merged={cnt_merged}, file1={cnt1}, file2={cnt2}")

        # 8. Vérification finale des thumbnails
        print("\n[VÉRIFICATION THUMBNAILS ORPHELINS]")
        cursor.execute("""
                    SELECT p.PlaylistItemId, p.ThumbnailFilePath
                    FROM PlaylistItem p
                    WHERE p.ThumbnailFilePath IS NOT NULL
                      AND NOT EXISTS (
                          SELECT 1 FROM IndependentMedia m 
                          WHERE m.FilePath = p.ThumbnailFilePath
                      )
                """)
        orphaned_thumbnails = cursor.fetchall()
        if orphaned_thumbnails:
            print(f"Avertissement : {len(orphaned_thumbnails)} thumbnails sans média associé")

        # 9. Finalisation playlists
        print("\n=== FUSION PLAYLISTS TERMINÉE ===")
        playlist_results = {
            'item_id_map': item_id_map,
            'marker_id_map': marker_id_map,
            'media_status': {
                'total_media': max_media_id,
                'orphaned_thumbnails': len(orphaned_thumbnails) if 'orphaned_thumbnails' in locals() else 0
            }
        }
        print(f"Résumé: {len(playlist_results.get('item_id_map', {}))} items, {len(playlist_results.get('marker_id_map', {}))} markers")

        # 11. Vérification de cohérence
        print("\n=== VERIFICATION COHERENCE ===")
        cursor.execute("""
            SELECT COUNT(*) 
              FROM PlaylistItem pi
             WHERE pi.PlaylistItemId NOT IN (
                    SELECT PlaylistItemId FROM PlaylistItemLocationMap
                    UNION
                    SELECT PlaylistItemId FROM PlaylistItemIndependentMediaMap
                )
        """)
        orphaned_items = cursor.fetchone()[0]
        status_color = "\033[91m" if orphaned_items > 0 else "\033[92m"
        print(f"{status_color}Éléments sans parent détectés (non supprimés) : {orphaned_items}\033[0m")

        # 12. Suppression des PlaylistItem orphelins
        with sqlite3.connect(merged_db_path) as conn_del:
            cur = conn_del.cursor()
            cur.execute("""
                DELETE FROM PlaylistItem
                 WHERE PlaylistItemId NOT IN (
                    SELECT PlaylistItemId FROM PlaylistItemLocationMap
                    UNION
                    SELECT PlaylistItemId FROM PlaylistItemIndependentMediaMap
                 )
            """)
            conn_del.commit()
        print("→ PlaylistItem orphelins supprimés")

        # 13. Optimisations finales
        print("\n=== DEBUT OPTIMISATIONS ===")

        # Définition de log_message **avant** son premier appel
        log_file = os.path.join(UPLOAD_FOLDER, "fusion.log")

        def log_message(message, log_type="INFO"):
            print(message)
            with open(log_file, "a") as f:
                f.write(f"[{log_type}] {datetime.now().strftime('%H:%M:%S')} - {message}\n")

        # 13.1 Reconstruction des index
        print("\nReconstruction des index...")
        cursor.execute("SELECT name FROM sqlite_master WHERE type='index'")
        indexes = [row[0] for row in cursor.fetchall() if not row[0].startswith('sqlite_autoindex_')]
        for index_name in indexes:
            try:
                cursor.execute(f"REINDEX {index_name}")
                log_message(f"Index reconstruit: {index_name}")
            except sqlite3.Error as e:
                log_message(f"ERREUR sur index {index_name}: {str(e)}", "ERROR")

        # 13.2 Vérification intégrité
        print("\nVérification intégrité base de données...")
        cursor.execute("PRAGMA quick_check")
        integrity_result = cursor.fetchone()[0]
        if integrity_result == "ok":
            log_message("Intégrité de la base: OK")
        else:
            log_message(f"ERREUR intégrité: {integrity_result}", "ERROR")

        # 13.3 Vérification clés étrangères
        cursor.execute("PRAGMA foreign_key_check")
        fk_issues = cursor.fetchall()
        if fk_issues:
            log_message(f"ATTENTION: {len(fk_issues)} problèmes de clés étrangères", "WARNING")
            for issue in fk_issues[:3]:
                log_message(f"- Problème: {issue}", "WARNING")
        else:
            log_message("Aucun problème de clé étrangère détecté")

        # --- 14. Finalisation ---
        # commit final et fermeture propre de la transaction playlists
        conn.commit()

        # Récapitulatif final
        print("\n=== RÉCAPITULATIF FINAL ===")
        print(f"{'Playlists:':<20}, {max_playlist_id}")
        print(f"{'Éléments:':<20}, {len(item_id_map)}")
        print(f"{'Médias:':<20}, {max_media_id}")
        print(f"{'Nettoyés:':<20}, {orphaned_deleted}")
        print(f"{'Intégrité:':<20}, {integrity_result}")
        if fk_issues:
            print(f"{'Problèmes FK:':<20} \033[91m{len(fk_issues)}\033[0m")
        else:
            print(f"{'Problèmes FK:':<20} \033[92mAucun\033[0m")

        # 16. Activation du WAL
        cursor.execute("PRAGMA journal_mode=WAL")
        cursor.execute("CREATE TABLE IF NOT EXISTS dummy_for_wal (id INTEGER PRIMARY KEY)")
        cursor.execute("INSERT INTO dummy_for_wal DEFAULT VALUES")
        cursor.execute("DELETE FROM dummy_for_wal")
        cursor.execute("DROP TABLE dummy_for_wal")
        conn.commit()
        conn.close()

        # Vérification du mode WAL
        with sqlite3.connect(merged_db_path) as test_conn:
            new_wal_status = test_conn.execute("PRAGMA journal_mode").fetchone()[0]
            print(f"Statut WAL après activation: {new_wal_status}")
            if new_wal_status != "wal":
                print("Avertissement: Échec de l'activation WAL")

        print("📍 Avant le résumé final")
        sys.stdout.flush()

        # 1️⃣ Mise à jour des LocationId résiduels
        print("\n=== MISE À JOUR DES LocationId RÉSIDUELS ===")
        merge_inputfields(merged_db_path, file1_db, file2_db, location_id_map)
        print("✔ Fusion InputFields terminée")
        location_replacements_flat = {
            old_id: new_id
            for (_, old_id), new_id in sorted(location_id_map.items())
        }

        print("⏳ Appel de update_location_references...")
        try:
            update_location_references(merged_db_path, location_replacements_flat)
            print("✔ Mise à jour des références LocationId terminée")
        except Exception as e:
            import traceback
            print(f"❌ ERREUR dans update_location_references : {e}")
            traceback.print_exc()

        with sqlite3.connect(merged_db_path) as conn:
            cleanup_playlist_item_location_map(conn)

        print("🟡 Après update_location_references")
        sys.stdout.flush()
        time.sleep(0.5)
        print("🟢 Avant suppression des tables MergeMapping_*")

        # 2️⃣ Suppression des tables MergeMapping_*
        print("\n=== SUPPRESSION DES TABLES MergeMapping_* ===")
        with sqlite3.connect(merged_db_path) as cleanup_conn:
            cleanup_conn.execute("PRAGMA busy_timeout = 5000")
            cur = cleanup_conn.cursor()
            cur.execute("""
                SELECT name
                FROM sqlite_master
                WHERE type='table'
                  AND LOWER(name) LIKE 'mergemapping_%'
            """)
            rows = cur.fetchall()
            tables_to_drop = [row[0] for row in rows]
            print(f"🧪 Résultat brut de la requête sqlite_master : {rows}")
            print(f"🧹 Tables MergeMapping_ détectées : {tables_to_drop}")
            for tbl in tables_to_drop:
                cur.execute(f"DROP TABLE IF EXISTS {tbl}")
                print(f"✔ Table supprimée : {tbl}")
            cleanup_conn.commit()

        # 🔍 Vérification juste avant la copie
        print("📄 Vérification taille et date de merged_userData.db juste avant la copie")
        print("📍 Fichier:", merged_db_path)
        print("🕒 Modifié le:", os.path.getmtime(merged_db_path))
        print("📦 Taille:", os.path.getsize(merged_db_path), "octets")
        with sqlite3.connect(merged_db_path) as check_conn:
            cur = check_conn.cursor()
            cur.execute("SELECT name FROM sqlite_master WHERE name LIKE 'MergeMapping_%'")
            leftover = [row[0] for row in cur.fetchall()]
            print(f"🧪 Tables restantes juste avant la copie (vérification finale): {leftover}")

        # Nettoyer les thumbnails orphelins
        with sqlite3.connect(merged_db_path) as conn_thumb:
            cur_thumb = conn_thumb.cursor()
            cur_thumb.execute("""
                    UPDATE PlaylistItem
                    SET ThumbnailFilePath = NULL
                    WHERE ThumbnailFilePath IS NOT NULL
                    AND ThumbnailFilePath != ''
                    AND NOT EXISTS (
                        SELECT 1 FROM IndependentMedia
                        WHERE FilePath = PlaylistItem.ThumbnailFilePath
                    )
                """)
            cleaned = cur_thumb.rowcount
            conn_thumb.commit()
            print(f"🧹 {cleaned} thumbnails orphelins mis à NULL")

        print("🧹 Libération mémoire et attente...")
        gc.collect()
        time.sleep(1.0)

        with sqlite3.connect(merged_db_path) as conn_drop_table: # Renommé
            conn_drop_table.execute("DROP TABLE IF EXISTS PlaylistItemMediaMap")
            print("🗑️ Table PlaylistItemMediaMap supprimée avant VACUUM.")

        # 6️⃣ Création d’une DB propre avec VACUUM INTO
        # --- DÉBUT DE L'ÉTAPE 4 ---
        # MISE À JOUR : Le fichier nettoyé sera créé avec un nom unique
        clean_filename = f"cleaned_merged_db_{unique_merge_id}.db" # Utilise l'UUID de la fusion
        clean_path = os.path.join(UPLOAD_FOLDER, clean_filename)
        # --- FIN DE L'ÉTAPE 4 ---

        print("🧹 VACUUM INTO pour générer une base nettoyée...")
        with sqlite3.connect(merged_db_path) as conn_vacuum:
            conn_vacuum.execute(f"VACUUM INTO '{clean_path}'")
        print(f"✅ Fichier nettoyé généré : {clean_path}")

        # ... (votre code avant) ...

        # 🧪 Création d'une copie debug (juste pour toi)
        # MISE À JOUR : Le nom de la copie debug inclura l'UUID
        debug_copy_path = os.path.join(UPLOAD_FOLDER, f"debug_cleaned_before_copy_{unique_merge_id}.db")
        shutil.copy(clean_path, debug_copy_path)
        print(f"📤 Copie debug créée : {debug_copy_path}")

        # 7️⃣ Copie vers destination finale officielle pour le frontend
        # ⛔ final_db_dest = os.path.join(UPLOAD_FOLDER, "userData.db")
        # ⛔ shutil.copy(clean_path, final_db_dest)
        # ⛔ print(f"✅ Copie finale pour frontend : {final_db_dest}")

        # ✅ On force l’usage uniquement du fichier debug (3 lignes d'ajout pour n'envoyer que le fichier)
        # --- DÉBUT DE LA CORRECTION DE L'ÉTAPE 6 ---
        final_db_dest = debug_copy_path  # <--- MODIFIEZ CETTE LIGNE
        print(
            f"🚫 Copie vers userData.db désactivée — envoi direct de {os.path.basename(final_db_dest)}")  # <--- MODIFIEZ AUSSI CE PRINT POUR REFLETER LE NOM UNIQUE

        # ✅ Forcer la génération des fichiers WAL et SHM sur userData.db
        try:
            print("🧪 Activation du mode WAL pour générer les fichiers -wal et -shm sur userData.db...")
            with sqlite3.connect(final_db_dest) as conn:
                conn.execute("PRAGMA journal_mode=WAL;")
                conn.execute("CREATE TABLE IF NOT EXISTS _Dummy (x INTEGER);")
                conn.execute("INSERT INTO _Dummy (x) VALUES (1);")
                conn.execute("DELETE FROM _Dummy;")
                conn.execute("DROP TABLE IF EXISTS _Dummy;")  # Suppression finale
                conn.commit()
            print("✅ WAL/SHM générés et _Dummy supprimée sur userData.db")
        except Exception as e:
            print(f"❌ Erreur WAL/SHM sur userData.db: {e}")

        # 8️⃣ Vérification finale dans userData.db
        with sqlite3.connect(final_db_dest) as final_check:
            cur = final_check.cursor()
            cur.execute("SELECT name FROM sqlite_master WHERE name LIKE 'MergeMapping_%'")
            tables_final = [row[0] for row in cur.fetchall()]
            # print("📋 Tables MergeMapping_ dans userData.db copié :", tables_final)
            print("📋 Tables MergeMapping_ dans debug_cleaned_before_copy.db :", tables_final)

        # À la toute fin, juste avant return
        os.remove(os.path.join(UPLOAD_FOLDER, "merge_in_progress"))

        # Forcer l'intégration du WAL dans le fichier principal
        with sqlite3.connect(final_db_dest) as conn_wal:
            conn_wal.execute("PRAGMA wal_checkpoint(TRUNCATE)")
            print("✅ WAL checkpoint TRUNCATE effectué sur le fichier final")

        elapsed = time.time() - start_time
        print(f"⏱️ Temps total du merge : {elapsed:.2f} secondes")
        debug_playlist_mappings(final_db_dest)
        debug_playlist_content(final_db_dest)

        # Vérifier qu'on a bien des liaisons avant de supprimer les orphelins
        with sqlite3.connect(final_db_dest) as conn_check:
            cur_check = conn_check.cursor()
            cur_check.execute("SELECT COUNT(*) FROM PlaylistItemIndependentMediaMap")
            media_links = cur_check.fetchone()[0]
            cur_check.execute("SELECT COUNT(*) FROM PlaylistItemLocationMap")
            loc_links = cur_check.fetchone()[0]
            print(f"🔍 Avant suppression orphelins: {media_links} liens média, {loc_links} liens location")
            if media_links + loc_links > 0:
                remove_orphaned_playlist_items(final_db_dest)
            else:
                print("⚠️ AUCUN lien détecté — suppression des orphelins annulée pour éviter perte de données")

        # ─── CORRECTION 27/12/2026 : finalisation JW Library ──────────────────
        # 1) Les triggers recopiés ont mis LastModified à jour pendant toute la
        #    fusion : on réécrit la date de fusion au format "...Z".
        # 2) VACUUM INTO a été fait AVANT cette étape dans l'ancien code et
        #    copie user_version/triggers (vérifié), mais on re-vérifie ici sur
        #    le fichier réellement livré et on corrige les PRAGMA si besoin.
        # 3) Contrôle qualité : en cas d'écart avec la base d'origine, la
        #    fusion échoue avec un message clair plutôt que de livrer une
        #    base cassée que JW Library refuserait ensuite en silence.
        finalize_lastmodified(final_db_dest, merge_date)
        with sqlite3.connect(final_db_dest, timeout=30) as conn_fix:
            conn_fix.execute("PRAGMA busy_timeout = 5000")
            with sqlite3.connect(base_db_path, timeout=30) as conn_src_fix:
                copy_db_pragmas(conn_src_fix, conn_fix)
            conn_fix.commit()
        verify_merged_db_like_jwlibrary(final_db_dest, base_db_path)

        # 5️⃣ Retour JSON final
        final_result = {
            "merged_file": os.path.basename(final_db_dest),
            "playlists": max_playlist_id,
            "merge_status": "done",
            "playlist_items": playlist_item_total,
            "media_files": max_media_id,
            "cleaned_items": orphaned_deleted,
            "integrity_check": integrity_result
        }
        sys.stdout.flush()
        print("🎯 Résumé final prêt à être envoyé au frontend.")
        print("🧪 Test accès à final_result:", final_result)
        return jsonify(final_result), 200

    except Exception as e:
        import traceback
        print("❌ Exception levée pendant merge_data !")
        traceback.print_exc()
        return jsonify({"error": f"Erreur dans merge_data: {str(e)}"}), 500

    finally:
        # --- DÉBUT DE L'ÉTAPE 7 : NETTOYAGE DES FICHIERS TEMPORAIRES UNIQUES ---
        # Supprimer le fichier fusionné principal (merged_userData_UUID.db)
        if 'merged_db_path' in locals() and os.path.exists(merged_db_path):
            try:
                os.remove(merged_db_path)
                print(f"🧹 Fichier intermédiaire supprimé : {merged_db_path}")
            except Exception as e:
                print(f"❌ Erreur lors de la suppression de '{merged_db_path}': {e}")

        if 'clean_path' in locals() and os.path.exists(clean_path) and clean_path != final_db_dest:
            try:
                os.remove(clean_path)
                print(f"🧹 Fichier nettoyé supprimé : {clean_path}")
            except Exception as e:
                print(f"❌ Erreur lors de la suppression de '{clean_path}': {e}")

        if 'debug_copy_path' in locals() and os.path.exists(debug_copy_path) and debug_copy_path != final_db_dest:
            try:
                os.remove(debug_copy_path)
                print(f"🧹 Fichier debug supprimé : {debug_copy_path}")
            except Exception as e:
                print(f"❌ Erreur lors de la suppression de '{debug_copy_path}': {e}")

        if conn:
            try:
                conn.close()
                print("❗ Connexion principale 'conn' fermée dans finally.")
            except Exception as e:
                print(f"❌ Erreur lors de la fermeture de la connexion 'conn' dans finally: {e}")


# === 🔒 Ancienne méthode de génération ZIP backend (désactivée avec JSZip) ===

# def create_userdata_zip():
#     print("🧹 Création du zip userData_only.zip après merge terminé...")
#
#     zip_filename = "userData_only.zip"
#     zip_path = os.path.join(UPLOAD_FOLDER, zip_filename)
#
#     debug_db_path = os.path.join(UPLOAD_FOLDER, "debug_cleaned_before_copy.db")
#     shm_path = debug_db_path + "-shm"
#     wal_path = debug_db_path + "-wal"
#
#     with zipfile.ZipFile(zip_path, 'w', compression=zipfile.ZIP_STORED) as zipf:
#         zipf.write(debug_db_path, arcname="userData.db")
#         if os.path.exists(shm_path):
#             zipf.write(shm_path, arcname="userData.db-shm")
#         if os.path.exists(wal_path):
#             zipf.write(wal_path, arcname="userData.db-wal")
#
#     print(f"✅ Fichier ZIP final prêt : {zip_path}")
#
#
# @app.route("/create_zip_after_merge")
# def create_zip_after_merge():
#     start_time = time.time()
#
#     try:
#         create_userdata_zip()
#
#         # 🔐 Suppression du verrou juste après création du ZIP
#         try:
#             os.remove(os.path.join(UPLOAD_FOLDER, "merge_in_progress"))
#             print("🧹 Verrou merge_in_progress supprimé après création ZIP.")
#         except FileNotFoundError:
#             print("⚠️ Aucun verrou à supprimer : merge_in_progress absent.")
#
#         elapsed = time.time() - start_time
#         print(f"📦 Temps de création du ZIP : {elapsed:.2f} secondes")
#
#         return jsonify({"status": "ZIP créé avec succès"}), 200
#
#     except Exception as e:
#         print(f"❌ Erreur création ZIP : {e}")
#         return jsonify({"error": str(e)}), 500
#
#
# @app.route("/download_userdata_zip")
# def download_userdata_zip():
#     zip_path = os.path.join(UPLOAD_FOLDER, "userData_only.zip")
#     if not os.path.exists(zip_path):
#         return jsonify({"error": "Fichier ZIP introuvable"}), 404
#     print(f"📥 Envoi du ZIP : {zip_path}")
#     return send_file(zip_path, as_attachment=True, download_name="userData_only.zip")


@app.route("/download_debug_db")
def download_debug_db():
    debug_path = os.path.join(UPLOAD_FOLDER, "debug_cleaned_before_copy.db")
    if not os.path.exists(debug_path):
        return jsonify({"error": "Fichier debug introuvable"}), 404
    print(f"📥 Envoi du fichier DEBUG : {debug_path}")
    return send_file(debug_path, as_attachment=True, download_name="userData.db")


@app.route("/download/debug")
def download_debug_copy():
    path = os.path.join(UPLOAD_FOLDER, "debug_cleaned_before_copy.db")
    if not os.path.exists(path):
        return jsonify({"error": "Fichier debug non trouvé"}), 404
    return send_file(path, as_attachment=True, download_name="debug_cleaned_before_copy.db")


from werkzeug.utils import secure_filename

@app.route("/download/<path:filename>")
def download_file(filename):
    if os.path.exists(os.path.join(UPLOAD_FOLDER, "merge_in_progress")):
        print("🛑 Tentative de téléchargement bloquée : merge encore en cours.")
        return jsonify({"error": "Le fichier est encore en cours de création"}), 503

    filename = secure_filename(filename)  # Évite les chemins du type ../../

    # Autoriser uniquement les fichiers générés avec l'UUID
    if not filename.startswith("debug_cleaned_before_copy_") or \
       not (filename.endswith(".db") or filename.endswith(".db-shm") or filename.endswith(".db-wal")):
        print(f"❌ Fichier refusé : {filename}")
        return jsonify({"error": "Fichier non autorisé"}), 400

    path = os.path.join(UPLOAD_FOLDER, filename)
    if not os.path.exists(path):
        print(f"❌ Fichier introuvable : {path}")
        return jsonify({"error": "Fichier introuvable"}), 404

    print(f"📥 Envoi du fichier : {filename}")
    response = send_file(path, as_attachment=True)
    response.headers.add("Access-Control-Allow-Origin", "*")
    return response


@app.errorhandler(Exception)
def handle_exception(e):
    response = jsonify({"error": str(e)})
    response.headers.add("Access-Control-Allow-Origin", "*")
    return response, 500


import json
from flask import Response


@app.route("/")
def index():
    message = {"message": "Le serveur Flask fonctionne 🎉"}
    return Response(
        response=json.dumps(message, ensure_ascii=False),
        status=200,
        mimetype='application/json'
    )


@app.route("/version")
def version_info():
    """Affiche la version du serveur en ligne (à vérifier après déploiement)."""
    return jsonify({
        "version": APP_VERSION,
        "date": APP_VERSION_DATE,
        "notes": APP_VERSION_NOTES,
        "statut": "✅ Serveur en ligne — pensez à comparer la version "
                  "affichée ici avec celle attendue (2.0.0 du 27/12/2026).",
    })


# Fichier local pour stocker les stats
MERGE_STATS_FILE = "merge_stats.json"
STATS_LOCK = threading.Lock()


import json
import os


def load_merge_stats():
    if not os.path.exists(MERGE_STATS_FILE):
        return {"success": 0, "error": 0}
    with open(MERGE_STATS_FILE, "r") as f:
        return json.load(f)


def save_merge_stats(stats):
    with open(MERGE_STATS_FILE, "w") as f:
        json.dump(stats, f)


@app.route("/track-merge", methods=["POST"])
def track_merge():
    try:
        data = request.get_json()
        status = data.get("status")
        if status not in ("success", "error"):
            return jsonify({"error": "Invalid status"}), 400

        with STATS_LOCK:
            stats = load_merge_stats()
            if status == "error":
                error_message = data.get("message", "Erreur inconnue")
                if "errors" not in stats:
                    stats["errors"] = []
                stats["errors"].append(error_message)
                stats["error"] = stats.get("error", 0) + 1
            else:
                stats["success"] = stats.get("success", 0) + 1

            save_merge_stats(stats)

        return jsonify({"message": f"{status} count updated"}), 200
    except Exception as e:
        print("❌ Erreur dans /track-merge :", e)
        return jsonify({"error": str(e)}), 500


@app.route("/get-merge-stats", methods=["GET"])
def get_merge_stats():
    with STATS_LOCK:
        stats = load_merge_stats()

    return Response(
        response=json.dumps(stats, ensure_ascii=False, indent=2),
        status=200,
        mimetype='application/json'
    )


if __name__ == '__main__':
    port = int(os.environ.get("PORT", 8000))
    app.run(host='0.0.0.0', port=port)

