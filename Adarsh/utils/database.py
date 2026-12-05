#(c) Adarsh-Goel
import datetime
import asyncio
import motor.motor_asyncio


class Database:
    def __init__(self, uri, database_name):
        self._client = motor.motor_asyncio.AsyncIOMotorClient(uri)
        self.db = self._client[database_name]
        self.col = self.db.users
        self._index_lock = asyncio.Lock()
        self._user_index_ready = False

    def new_user(self, id):
        return dict(
            id=id,
            join_date=datetime.date.today().isoformat()
        )

    async def _ensure_user_index(self):
        if self._user_index_ready:
            return
        async with self._index_lock:
            if self._user_index_ready:
                return
            # A unique key prevents concurrent registrations from creating
            # duplicate user documents. Existing duplicate data must be
            # cleaned up once before this index can be created.
            await self.col.create_index("id", unique=True)
            self._user_index_ready = True

    async def add_user(self, id):
        user_id = int(id)
        await self._ensure_user_index()
        await self.col.update_one(
            {"id": user_id},
            {"$setOnInsert": self.new_user(user_id)},
            upsert=True
        )

    async def add_user_pass(self, id, ag_pass):
        user_id = int(id)
        await self._ensure_user_index()
        await self.col.update_one(
            {"id": user_id},
            {
                "$set": {"ag_p": ag_pass},
                "$setOnInsert": self.new_user(user_id)
            },
            upsert=True
        )
    
    async def get_user_pass(self, id):
        user_pass = await self.col.find_one({'id': int(id)})
        return user_pass.get("ag_p", None) if user_pass else None
    
    async def is_user_exist(self, id):
        user = await self.col.find_one({'id': int(id)})
        return True if user else False

    async def total_users_count(self):
        count = await self.col.count_documents({})
        return count

    async def get_all_users(self):
        all_users = self.col.find({})
        return all_users

    async def delete_user(self, user_id):
        await self.col.delete_many({'id': int(user_id)})
