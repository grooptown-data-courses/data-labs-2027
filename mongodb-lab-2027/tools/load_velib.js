// load_velib.js — loads the Vélib' lab dataset (same zip as the PySpark lab) into the `velib` database.
// Run by the `loader` service of docker-compose.yml:  mongosh "mongodb://mongo1:27017/velib?replicaSet=rs0" /lab/tools/load_velib.js
// Input : /lab/data/raw/stationfeed/station_information/*/station_information.json   (GBFS reference file)
//         /lab/data/raw/stationfeed/station_status/*/station_status_*.json             (one GBFS poll every 5 min)
// Output: velib.stations   one document per station of the reference file, _id = station_id
//         velib.status     one document per (poll file, station): the raw poll, flattened, NOT cleaned
//         velib.load_log   one document per input file (loaded / unreadable)
// Deliberately NOT cleaned (you find it in the lab): duplicate "_retry" polls, values -1 or above capacity,
// stations missing from the reference file. Unreadable (truncated) files are skipped and logged.
// Idempotent: does nothing once a load has finished (one load_log document per poll file), unless RELOAD=1.
// State before load (lab-authoring rule 13): it refuses, and names the way out, when
//   - the dataset is not unzipped, or a folder of it is empty;
//   - the server is not the PRIMARY of the replica set rs0 (docker compose starts it first);
//   - velib already holds documents but no finished load (written by hand before the load, or a load stopped
//     halfway): it would otherwise call that half-database "loaded". Way out: RELOAD=1 docker compose up loader.

const fs = require('fs');
const path = require('path');

const ROOT = (process.env.DATA_ROOT || '/lab/data') + '/raw/stationfeed';
const velib = db.getSiblingDB('velib');

if (!fs.existsSync(ROOT)) {
  print(`ERROR: ${ROOT} not found. Unzip velib-lab-data.zip into the data/ folder next to docker-compose.yml.`);
  quit(2);
}

function listJson(dir) {
  const out = [];
  if (!fs.existsSync(dir)) return out;
  for (const entry of fs.readdirSync(dir, { withFileTypes: true })) {
    const p = path.join(dir, entry.name);
    if (entry.isDirectory()) out.push(...listJson(p));
    else if (entry.name.endsWith('.json')) out.push(p);
  }
  return out.sort();
}

const infoFiles = listJson(path.join(ROOT, 'station_information'));
const pollFiles = listJson(path.join(ROOT, 'station_status'));
if (infoFiles.length === 0 || pollFiles.length === 0) {
  print(`ERROR: ${ROOT} holds ${infoFiles.length} station_information and ${pollFiles.length} station_status JSON files.` +
        ' Unzip velib-lab-data.zip again into data/ (python3 -m zipfile -e velib-lab-data.zip data), then: docker compose up loader');
  quit(2);
}

// The target must be ready: the PRIMARY of the replica set rs0 (the mongo1 healthcheck initiates it).
const hello = db.hello();
if (!hello.isWritablePrimary || hello.setName !== 'rs0') {
  print(`ERROR: this MongoDB is not the PRIMARY of the replica set rs0 (set=${hello.setName || 'none'}).` +
        ' Start the lab first: docker compose up -d (the loader waits for mongo1 to be healthy), then: docker compose up loader');
  quit(2);
}

// Already loaded? Only a FINISHED load counts: one load_log document per poll file and the stations present.
const logged = velib.load_log.countDocuments();
const nStations = velib.stations.countDocuments();
const nStatus = velib.status.estimatedDocumentCount();
const finished = nStations > 0 && logged === pollFiles.length;
if (process.env.RELOAD !== '1') {
  if (finished) {
    print(`velib already loaded (${nStations} stations, ${nStatus} status documents, ${logged} poll files logged).` +
          ' Set RELOAD=1 to reload.');
    quit(0);
  }
  const used = velib.getCollectionNames().filter((c) => !c.startsWith('system.'));
  if (used.length > 0) {
    print(`REFUSED: the velib database already holds data (${used.join(', ')}; ${nStations} stations,` +
          ` ${nStatus} status documents, ${logged} of ${pollFiles.length} poll files logged) but no finished load.`);
    print('  Written by hand before the load, or a load stopped halfway: every number of the lab would be wrong.');
    print('  Way out (drops velib and loads it again; your files in my_answers/ are not touched):');
    print('    RELOAD=1 docker compose up loader');
    quit(3);
  }
}
velib.dropDatabase();

const toLong = (n) => Long.fromString(String(n));
const toDate = (epochSeconds) => new Date(epochSeconds * 1000);

// 1. Reference file -> stations
const info = JSON.parse(fs.readFileSync(infoFiles[infoFiles.length - 1], 'utf8'));
velib.stations.insertMany(info.data.stations.map((s) => ({
  _id: toLong(s.station_id),
  station_code: s.stationCode,
  name: s.name,
  lat: s.lat,
  lon: s.lon,
  capacity: s.capacity,
})));

// 2. Poll files -> status (one document per station and poll)
let loaded = 0, unreadable = 0, docs = 0;
for (const file of pollFiles) {
  const name = path.basename(file);
  let poll;
  try {
    poll = JSON.parse(fs.readFileSync(file, 'utf8'));
  } catch (e) {
    unreadable++;
    velib.load_log.insertOne({ file: name, status: 'unreadable', error: String(e.message).slice(0, 120) });
    continue;
  }
  const polledAt = toDate(poll.lastUpdatedOther);
  const batch = poll.data.stations.map((s) => ({
    station_id: toLong(s.station_id),
    station_code: s.stationCode,
    polled_at: polledAt,
    last_reported: toDate(s.last_reported),
    num_bikes_available: s.num_bikes_available,
    // GBFS publishes [{mechanical: 18}, {ebike: 9}]: reshaped into an array of {type, count}
    bike_types: (s.num_bikes_available_types || []).map((o) => {
      const [type, count] = Object.entries(o)[0];
      return { type, count };
    }),
    num_docks_available: s.num_docks_available,
    is_installed: s.is_installed === 1,
    is_renting: s.is_renting === 1,
    is_returning: s.is_returning === 1,
    source_file: name,
  }));
  velib.status.insertMany(batch, { ordered: false });
  velib.load_log.insertOne({ file: name, status: 'loaded', stations: batch.length, polled_at: polledAt });
  loaded++; docs += batch.length;
}

print(`stations: ${velib.stations.countDocuments()} | poll files loaded: ${loaded} | unreadable: ${unreadable} | status documents: ${docs}`);
print('velib database ready.');
