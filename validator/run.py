"""Runs the MobilityData validator on the published feeds now and then, for the dashboard."""
import json
import os
import shutil
import subprocess
import time
import urllib.request
import zipfile

APP = os.environ.get('APP_URL', 'http://app:8507')
DATA = os.environ.get('DATA_DIR', '/data')
EVERY = float(os.environ.get('VALIDATION_HOURS', '6')) * 3600
HEAP = os.environ.get('VALIDATION_HEAP', '10g')
JAR = '/app/gtfs-realtime-validator-webapp-1.0.0-SNAPSHOT.jar'
WORK = '/tmp/validation'
FEEDS = {'trips': '/gtfs-rt-trips-idfm', 'alerts': '/gtfs-rt-alerts-idfm'}
# The validator is older than the Fares v2 files and cannot read them: it gets only what it checks against
TABLES = ['agency.txt', 'stops.txt', 'routes.txt', 'trips.txt', 'stop_times.txt', 'calendar.txt',
          'calendar_dates.txt', 'frequencies.txt']
EXAMPLES = 5


def reduce_gtfs(source, target):
    with zipfile.ZipFile(source) as full, zipfile.ZipFile(target, 'w', zipfile.ZIP_DEFLATED, compresslevel=1) as slim:
        for name in TABLES:
            if name in full.namelist():
                with full.open(name) as read, slim.open(name, 'w', force_zip64=True) as write:
                    shutil.copyfileobj(read, write, 1 << 20)


def is_new_trip(rule, occurrence):
    """This validator predates NEW: on our unmatched trips (EJ-…) it sees no relationship at all, so it
    reports it missing (W009) and looks for them in the GTFS (E003)."""
    prefix = occurrence['prefix']
    return rule['errorId'] in ('E003', 'W009') and prefix.startswith('trip_id EJ-') and 'stop_sequence' not in prefix


def report(path, ignored):
    with open(path) as file:
        for result in json.load(file):
            rule = result['errorMessage']['validationRule']
            occurrences = [o for o in result['occurrenceList'] if not is_new_trip(rule, o)]
            ignored.extend(o for o in result['occurrenceList'] if is_new_trip(rule, o))
            if not occurrences:
                continue
            yield {'id': rule['errorId'], 'severity': rule['severity'], 'title': rule['title'],
                   'count': len(occurrences),
                   'examples': [f"{o['prefix']} {rule['occurrenceSuffix']}" for o in occurrences[:EXAMPLES]]}


def validate():
    started = time.time()
    shutil.rmtree(WORK, ignore_errors=True)
    os.makedirs(WORK)
    reduce_gtfs(f'{DATA}/IDFM-gtfs-enriched.zip', f'{WORK}/gtfs.zip')
    for name, route in FEEDS.items():
        os.mkdir(f'{WORK}/{name}')
        with urllib.request.urlopen(APP + route, timeout=60) as response, open(f'{WORK}/{name}/{name}.pb', 'wb') as file:
            shutil.copyfileobj(response, file)
    ignored, rules = [], []
    # One run per feed: files of one directory are taken for successive versions of the same feed
    for name in FEEDS:
        subprocess.run(['java', f'-Xmx{HEAP}', '-Dorg.slf4j.simpleLogger.defaultLogLevel=warn', '-cp', JAR,
                        'edu.usf.cutr.gtfsrtvalidator.lib.Main', '-gtfs', f'{WORK}/gtfs.zip',
                        '-gtfsRealtimePath', f'{WORK}/{name}', '-ignoreShapes', 'yes'],
                       check=True, timeout=1800, stdout=subprocess.DEVNULL)
        rules += [dict(rule, feed=name) for rule in report(f'{WORK}/{name}/{name}.pb.results.json', ignored)]
    return {'rules': rules, 'ignored': len(ignored), 'seconds': round(time.time() - started)}


def publish(result):
    with open(f'{DATA}/validation.tmp', 'w') as file:
        json.dump(result, file)
    os.chmod(f'{DATA}/validation.tmp', 0o644)
    os.replace(f'{DATA}/validation.tmp', f'{DATA}/validation.json')


while True:
    try:
        result = validate()
        publish(dict(result, at=int(time.time())))
        print(f"validated in {result['seconds']} s: {len(result['rules'])} rules raised", flush=True)
        wait = EVERY
    except Exception as error:
        # The application is still loading, or the run failed: try again soon
        print(f'validation failed: {error}', flush=True)
        wait = 600
    finally:
        shutil.rmtree(WORK, ignore_errors=True)
    time.sleep(wait)
