print("Script started")
import csv
import re
from traceback import print_stack
import redis
from redis.commands.search.field import TextField, NumericField, TagField
from redis.commands.search.indexDefinition import IndexDefinition, IndexType
from redis.commands.search.query import Query
import sys


class Redis_Client():
    redis = None

    def __init__(self):
        self.redis = self.redis

    # -----------------------------------------------------------------------
    # connect()
    # -----------------------------------------------------------------------
    def connect(self):
        print("Trying to connect...")
        try:
            self.redis = redis.Redis(
                host="cactus-mine-birds-96551.db.redis.io",
                port=11713,
                db=0,
                username="default",
                password="**********************",
                decode_responses=True
            )
            print("Redis object created...")
            self.redis.ping()
            print("Connect to Redis.")
        except Exception as e:
            print(f"Error: {e}")

    # -----------------------------------------------------------------------
    # load_users()
    # -----------------------------------------------------------------------
    def load_users(self, file):
        """
        Load users.txt into Redis.

        Data structure: Redis HASH  →  key = "user:<id>"  (e.g. "user:1")
                        Each field/value pair in the hash corresponds to one
                        attribute (first_name, last_name, email, gender, …).

        The file format is space-separated quoted tokens on each line:
            "user:1" "first_name" "Mohammed" "last_name" "Ahern" ...
        We parse every line into (key, field, value, field, value, …) tuples
        and store them with HSET via a pipeline for efficiency.
        """
        result = 0
        pipe = self.redis.pipeline()

        with open(file, "r", encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue

                # Extract all quoted tokens from the line
                tokens = re.findall(r'"([^"]*)"', line)
                if len(tokens) < 3:
                    continue

                key = tokens[0]          # e.g. "user:1"
                mapping = {}
                # tokens[1:] come in (field, value) pairs
                for i in range(1, len(tokens) - 1, 2):
                    mapping[tokens[i]] = tokens[i + 1]

                pipe.hset(key, mapping=mapping)
                result += 1

        pipe.execute()
        print("Load data for user")
        print(result)
        return result

    # -----------------------------------------------------------------------
    # load_scores()
    # -----------------------------------------------------------------------
    def load_scores(self):
        """
        Load userscores.csv into Redis.

        Data structure: Redis SORTED SET  →  key = "leaderboard:<n>"
                        Member = user id string (e.g. "user:3")
                        Score  = numeric score value

        A sorted set is the natural Redis data structure for leaderboards:
        ZADD adds/updates members with their score, and ZREVRANGE /
        ZREVRANGEBYSCORE retrieve members in descending score order.

        CSV format: user:id,score,leaderboard
        """
        pipe = self.redis.pipeline()

        with open("userscores.csv", "r", encoding="utf-8") as f:
            reader = csv.DictReader(f)
            for row in reader:
                user_id    = row["user:id"].strip()      # e.g. "user:3"
                score      = float(row["score"].strip())
                leaderboard = row["leaderboard"].strip()  # e.g. "2"
                lb_key     = f"leaderboard:{leaderboard}"
                pipe.zadd(lb_key, {user_id: score})

        result = pipe.execute()
        print("load data for scores")
        return result

    # -----------------------------------------------------------------------
    # query1()  –  all attributes of a user by usr id
    # -----------------------------------------------------------------------
    def query1(self, usr):
        """
        Return all attributes of the user whose numeric id equals `usr`.
        Uses HGETALL on the hash key "user:<usr>".
        """
        print("Executing query 1.")
        key = f"user:{usr}"
        result = self.redis.hgetall(key)
        print(result)
        return result

    # -----------------------------------------------------------------------
    # query2()  –  coordinates of a user by usr id
    # -----------------------------------------------------------------------
    def query2(self, usr):
        """
        Return the longitude and latitude of the user with numeric id `usr`.
        Uses HMGET on the hash key "user:<usr>" to fetch only those two fields.
        """
        print("Executing query 2.")
        key = f"user:{usr}"
        longitude, latitude = self.redis.hmget(key, "longitude", "latitude")
        coordinates = {"longitude": longitude, "latitude": latitude}
        print(coordinates)
        return coordinates

    # -----------------------------------------------------------------------
    # query3()  –  keys and last names of users whose id does NOT start with
    #              an odd digit, using SCAN starting at cursor 1280
    # -----------------------------------------------------------------------
    def query3(self):
        """
        Get the keys and last names of users whose ids do NOT start with an
        odd number (i.e. the first digit of the numeric id is 0, 2, 4, 6, or 8).

        Uses Redis SCAN starting at cursor=1280 with MATCH "user:*" and
        COUNT 100 so that we iterate only a small portion of the keyspace
        per call (non-blocking, incremental scan).
        """
        print("Executing query 3.")

        userids      = []
        result_lastnames = []

        cursor = 1280          # start the scan at cursor 1280 as required
        count  = 100           # how many elements to hint per call

        while True:
            cursor, keys = self.redis.scan(cursor=cursor, match="user:*", count=count)

            for key in keys:
                # Extract the numeric part of "user:<n>"
                parts = key.split(":")
                if len(parts) != 2:
                    continue
                numeric_id = parts[1]
                if not numeric_id:
                    continue
                first_digit = numeric_id[0]
                # Keep only ids that do NOT start with an odd digit
                if first_digit in ("1", "3", "5", "7", "9"):
                    continue

                last_name = self.redis.hget(key, "last_name")
                userids.append(key)
                result_lastnames.append(last_name)

            # cursor == 0 means the full scan is complete
            if cursor == 0:
                break

        print(userids, result_lastnames)
        return userids, result_lastnames

    # -----------------------------------------------------------------------
    # query4()  –  female users in China or Russia with latitude 40–46
    # -----------------------------------------------------------------------
    def query4(self):
        """
        Return female users in China or Russia with latitude between 40 and 46.

        Requires a secondary RediSearch index.  The index is created here if
        it does not already exist.

        Index fields:
            gender     → TextField   (searched with full-text / filter)
            country    → TagField    (exact tag match; supports OR with |)
            latitude   → NumericField
            first_name → TextField

        The FT.SEARCH query:
            @gender:(female) @country:{China|Russia} @latitude:[40 46]
        """
        print("Executing query 4.")

        INDEX_NAME = "idx:users"

        # Create the index (ignore error if it already exists)
        try:
            self.redis.ft(INDEX_NAME).create_index(
                fields=[
                    TextField("gender"),
                    TagField("country"),
                    NumericField("latitude"),
                    TextField("first_name"),
                ],
                definition=IndexDefinition(prefix=["user:"], index_type=IndexType.HASH),
            )
        except Exception:
            pass  # index already exists

        query = (
            Query("@gender:(female) @country:{China|Russia} @latitude:[40 46]")
            .return_fields("first_name", "last_name", "gender", "country", "latitude")
            .paging(0, 100)
        )

        result = self.redis.ft(INDEX_NAME).search(query)
        for doc in result.docs:
            print(doc)
        return result

    # -----------------------------------------------------------------------
    # query5()  –  email ids of top-10 players in leaderboard:2
    # -----------------------------------------------------------------------
    def query5(self):
    
        print("Executing query 5.")

        # Get top-10 members (user ids) from leaderboard:2 in descending order
        top10 = self.redis.zrevrange("leaderboard:2", 0, 9)

        result = []
        for user_id in top10:
            email = self.redis.hget(user_id, "email")
            result.append((user_id, email))

        print(result)
        return result
    
    
    def delete_users(self, hashes):
        pipe = self.redis.pipeline()
        for hash in hashes:
            pipe.delete(hash)
        result = pipe.execute()
        print("Deleted users:", hashes)
        return result

    def delete_all(self):
        self.redis.flushdb()
        print("Deleted all data from DB.")


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------
rs = Redis_Client()
rs.connect()

# rs.load_users("users.txt")
# rs.load_scores()

rs.delete_users(["user:1", "user:2"])

# rs.query1(299)
# rs.query2(2836)
# rs.query3()
# rs.query4()
# rs.query5()
