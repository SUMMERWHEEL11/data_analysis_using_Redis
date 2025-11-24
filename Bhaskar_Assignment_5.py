# Bhaskar_Assignment_5.py
import csv
import re
from traceback import print_stack
import redis
import sys
from typing import Tuple, List, Dict, Any

class Redis_Client():
    redis = None

    def __init__(self):
        self.redis = None

    """
    Connect to redis with "host", "port", "db", "username" and "password".
    If host contains ':port' it will split them.
    """
    def connect(self,
                host: str = 'redis-17705.c266.us-east-1-3.ec2.cloud.redislabs.com:17705',
                port: int = 17705,
                db: int = 0,
                username: str = 'default',
                password: str = 'C1ItJXXLKrIik65oeTM1SX12jaJZ2BvP',
                ssl: bool = False):
        try:
            # allow host with colon e.g. "host:17705"
            if ':' in host and host.count(':') == 1:
                h, p = host.split(':')
                try:
                    port = int(p)
                    host = h
                except:
                    pass

            self.redis = redis.Redis(
                host=host,
                port=port,
                db=db,
                username=username,
                password=password,
                decode_responses=True,
                ssl=ssl
            )

            self.redis.ping()
            print("Successfully connected to Redis.")
        except Exception as e:
            print(f"Error connecting to Redis: {e}")
            print_stack()
            raise

    """
    Load the users dataset into Redis DB.
    Each user is stored as a Redis hash with key like "user:123".
    """
    def load_users(self, file_path: str = "users.txt") -> int:
        result = 0
        print(f"Loading users from: {file_path}")
        pipe = self.redis.pipeline()
        pattern = re.compile(r'"([^"]*)"')

        try:
            with open(file_path, 'r', encoding='utf-8') as f:
                for line in f:
                    if not line.strip():
                        continue

                    items = pattern.findall(line)
                    if not items:
                        continue

                    redis_key = items[0]  # e.g., user:299
                    # build mapping
                    user_data = {}
                    for i in range(1, len(items), 2):
                        if i+1 < len(items):
                            key = items[i]
                            value = items[i+1]
                            # optional: store numeric id separately as 'usr'
                            if key == "first_name":
                                user_data['usr'] = redis_key.split(':')[-1]
                            user_data[key] = value

                    if user_data:
                        pipe.hset(redis_key, mapping=user_data)
                        # if lat/lon present, also add to geo set (best-effort)
                        lon = user_data.get('longitude')
                        lat = user_data.get('latitude')
                        if lon and lat:
                            try:
                                pipe.geoadd("users:geo", {redis_key: (float(lon), float(lat))})
                            except Exception:
                                pass
                        result += 1

                pipe.execute()
            print(f"Successfully loaded {result} users.")
        except FileNotFoundError:
            print(f"Users file not found: {file_path}")
        except Exception as e:
            print(f"Error loading users: {e}")
            print_stack()

        return result

    """
    Load the scores dataset into Redis DB (sorted set 'leaderboard:2').
    Accepts multiple CSV header styles and uses local file userscores.csv by default.
    """
    def load_scores(self, file_path: str = "userscores.csv"):
        print(f"Loading scores from: {file_path}")
        pipe = self.redis.pipeline()
        loaded = 0
        try:
            with open(file_path, 'r', encoding='utf-8') as f:
                reader = csv.reader(f)
                # peek header
                header = next(reader)
                headers_low = [h.strip().lower() for h in header]

                # determine columns
                user_col = None
                score_col = None
                # common header names
                for name in ['user', 'user:id', 'user_id', 'userid', 'user id']:
                    if name in headers_low:
                        user_col = headers_low.index(name)
                        break
                for name in ['score', 'points', 'value']:
                    if name in headers_low:
                        score_col = headers_low.index(name)
                        break
                # fallback to first two columns
                if user_col is None:
                    user_col = 0
                if score_col is None:
                    score_col = 1

                for row in reader:
                    if len(row) <= max(user_col, score_col):
                        continue
                    raw_user = row[user_col].strip()
                    # normalize user -> member (either 'user:123' or 'user:ID')
                    if raw_user.startswith("user:"):
                        member = raw_user
                    else:
                        # sometimes CSV has 'user:123' inside cell or '123'
                        if ':' in raw_user:
                            member = raw_user
                        else:
                            member = f"user:{raw_user}"

                    # parse score
                    score_raw = row[score_col].strip()
                    try:
                        score = float(score_raw)
                    except:
                        # remove non-numeric chars
                        import re as _re
                        s_clean = _re.sub(r'[^\d.-]', '', score_raw)
                        try:
                            score = float(s_clean) if s_clean else 0.0
                        except:
                            score = 0.0

                    pipe.zadd("leaderboard:2", {member: score})
                    loaded += 1

                pipe.execute()
            print(f"Loaded {loaded} scores into leaderboard:2.")
        except FileNotFoundError:
            print(f"Scores file not found: {file_path}")
        except Exception as e:
            print(f"Error loading scores: {e}")
            print_stack()

        return loaded

    """
    Return all attributes of the user by usr (numeric id or 'user:ID').
    """
    def query1(self, usr):
        print(f"Executing query1 for user: {usr}")
        key = f"user:{usr}" if not str(usr).startswith("user:") else str(usr)
        res = self.redis.hgetall(key)
        print("Query1 result:", res)
        return res

    """
    Return the coordinate (longitude and latitude) of the user by usr.
    Tries GEO position first, then the hash fields.
    """
    def query2(self, usr) -> Tuple[Any, Any]:
        print(f"Executing query2 for user: {usr}")
        key = f"user:{usr}" if not str(usr).startswith("user:") else str(usr)
        try:
            pos = self.redis.geopos("users:geo", key)
            if pos and pos[0]:
                print("Query2 (GEO):", pos[0])
                return pos[0]
        except Exception:
            pass
        data = self.redis.hmget(key, ["longitude", "latitude"])
        print("Query2 (HASH):", data)
        return data

    """
    Get (key, last_name) for users whose IDs do not start with an odd number.
    Uses SCAN starting with cursor 1280 (per assignment).
    """
    def query3(self):
        print("Executing query3...")
        cursor = 1280
        results = []
        scanned = 0
        # guard to avoid infinite loops
        MAX_SCAN = 200000

        try:
            while True:
                cursor, keys = self.redis.scan(cursor=cursor, match="user:*", count=500)
                scanned += len(keys)
                pipe = self.redis.pipeline()
                to_check = []
                for k in keys:
                    uid = k.split(":", 1)[1] if ":" in k else k
                    if uid and uid[0].isdigit():
                        if int(uid[0]) % 2 == 0:
                            to_check.append(k)
                            pipe.hget(k, "last_name")
                lastnames = pipe.execute() if to_check else []
                for k, ln in zip(to_check, lastnames):
                    results.append((k, ln))
                if cursor == 0 or scanned > MAX_SCAN:
                    break
        except Exception as e:
            print("Error in query3:", e)
            print_stack()

        print(f"Query3 found {len(results)} entries (scanned ~{scanned}).")
        return results

    """
    Fallback query4: Return female users in China or Russia with latitude between 40 and 46.
    Uses SCAN + HMGET (no RediSearch).
    """
    def query4(self):
        print("Executing query4 (fallback scan)...")
        results = []
        cursor = 0
        try:
            while True:
                cursor, keys = self.redis.scan(cursor=cursor, match="user:*", count=500)
                if not keys:
                    if cursor == 0:
                        break
                    continue
                # fetch only needed fields
                pipe = self.redis.pipeline()
                for k in keys:
                    pipe.hmget(k, ["gender", "country", "latitude", "first_name", "last_name", "email"])
                rows = pipe.execute()
                for k, row in zip(keys, rows):
                    if not row or len(row) < 3:
                        continue
                    gender, country, latitude = row[0], row[1], row[2]
                    if not gender or not country or not latitude:
                        continue
                    try:
                        lat = float(latitude)
                    except:
                        continue
                    if gender.strip().lower() == "female" and country in ("China", "Russia") and 40.0 <= lat <= 46.0:
                        results.append({
                            "key": k,
                            "gender": gender,
                            "country": country,
                            "latitude": lat,
                            "first_name": row[3] if len(row) > 3 else None,
                            "last_name": row[4] if len(row) > 4 else None,
                            "email": row[5] if len(row) > 5 else None
                        })
                if cursor == 0:
                    break
        except Exception as e:
            print("Error in query4:", e)
            print_stack()

        print(f"Query4 (fallback) found {len(results)} entries.")
        return results

    """
    Get the email ids of the top 10 players (by score) in leaderboard:2.
    """
    def query5(self):
        print("Executing query5...")
        try:
            top_members = self.redis.zrevrange("leaderboard:2", 0, 9)
            emails = []
            pipe = self.redis.pipeline()
            for m in top_members:
                # m might be 'user:123' or '123'
                if m.startswith("user:"):
                    member_key = m
                else:
                    member_key = f"user:{m}"
                pipe.hget(member_key, "email")
            emails = pipe.execute() if top_members else []
            print("Query5 emails:", emails)
            return emails
        except Exception as e:
            print("Error in query5:", e)
            print_stack()
            return []

# ----------------- run as script -----------------
if __name__ == "__main__":
    rc = Redis_Client()
    # You can change host/port/credentials here if needed
    rc.connect()

    print("\n--- Loading Data (if needed) ---")
    # default files in the current folder
    rc.load_users("users.txt")
    rc.load_scores("userscores.csv")

    print("\n--- Query 1 ---")
    rc.query1(299)

    print("\n--- Query 2 ---")
    rc.query2(2836)

    print("\n--- Query 3 ---")
    rc.query3()

    print("\n--- Query 4 ---")
    rc.query4()

    print("\n--- Query 5 ---")
    rc.query5()
