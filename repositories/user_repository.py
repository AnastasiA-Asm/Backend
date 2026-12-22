from clients.postgres.user_storage import UserPostgresStorage


class UserRepository:
    def __init__(self, storage=UserPostgresStorage):
        self.storage = storage

    async def create_user(self, connection, **fields):
        return await self.storage.create_user(connection, **fields)


create_user = UserRepository().create_user
