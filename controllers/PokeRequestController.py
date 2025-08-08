import json 
import logging
import os
from azure.storage.blob import BlobServiceClient
from dotenv import load_dotenv

from fastapi import HTTPException
from models.PokeRequest import PokemonRequest
from utils.database import Database 
from utils.AQueue import AQueue
from utils.ABlob import ABlob


# configurar el logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

load_dotenv()


async def select_pokemon_request( id: int ):
    try:
        query = "select * from pokequeue.requests where id = ?"
        params = (id,)
        result = await Database.execute_query_json( query , params )
        return result
    except Exception as e:
        logger.error( f"Error selecting report request {e}" )
        raise HTTPException( status_code=500 , detail="Internal Server Error" )


async def update_pokemon_request( pokemon_request: PokemonRequest) -> dict:
    try:
        query = " exec pokequeue.update_poke_request ?, ?, ? "
        if not pokemon_request.url:
            pokemon_request.url = "";

        params = ( pokemon_request.id, pokemon_request.status, pokemon_request.url  )
        result = await Database.execute_query_json( query , params, True )
        return result
    except Exception as e:
        logger.error( f"Error updating report request {e}" )
        raise HTTPException( status_code=500 , detail="Internal Server Error" )


async def insert_pokemon_request( pokemon_request: PokemonRequest) -> dict:
    try:
        logger.info(f'sample size: {pokemon_request.sample_size}')
        query = " exec pokequeue.create_poke_request ?, ? "
        if pokemon_request.sample_size and pokemon_request.sample_size < 0:
           raise HTTPException(status_code=400, detail='sample size should be greater than 0')
        
        params = ( pokemon_request.pokemon_type, pokemon_request.sample_size )
        result = await Database.execute_query_json( query , params, True )
        logger.info(f'result: {result}')

        await AQueue().insert_message_on_queue( json.dumps(result[0]) )

        return result
    except Exception as e:
        logger.error( f"Error inserting report reques {e}" )
        raise HTTPException( status_code=500 , detail="Internal Server Error" )


async def get_all_request() -> dict:
    query = """
        select 
            r.id as ReportId
            , s.description as Status
            , r.type as PokemonType
            , r.url 
            , r.created 
            , r.updated
        from pokequeue.requests r 
        inner join pokequeue.status s 
        on r.id_status = s.id 
    """
    result = await Database.execute_query_json( query  )
    return result


# new tasks assigned
async def delete_report(id: int) -> dict:
   # verify csv exists on DB
   try:
    pokemon_result = await select_pokemon_request(id)
    if not pokemon_result:
      raise HTTPException(status_code=404, detail="Pokemon not found")
   except Exception as e:
    logger.error(f'error while deleting pokemon... {str(e)}')
   # delete csv from blob storage
   try:
    blob_name = f"poke_report_{id}.csv"
    blob_service_client = BlobServiceClient.from_connection_string( os.getenv('AZURE_STORAGE_CONNECTION_STRING'))
    blob_client = blob_service_client.get_blob_client( container = os.getenv('BLOB_CONTAINER_NAME'), blob=blob_name )
    if blob_client.exists():
      blob_client.delete_blob()
    else:
       logger.error(f'could not delete blob {blob_name}') 
       raise HTTPException(status_code=500, detail='could not get blob')
   except Exception as e:
    logger.error(f'could not delete report')
    raise HTTPException(status_code=500, detail=f'error while deleting report {str(e)}')

   # delete entry in DB 
   try:
    query = "DELETE FROM pokequeue.requests WHERE id = ?"
    await Database.execute_query_json(query, (id,), needs_commit=True)
   except Exception as e:
    logger.error(f'could not delete entry in database... {str(e)}')
    raise HTTPException(status_code=500, detail=f'could not delete from database {str(e)}')

   return { "success": True, "message": "Report was deleted" } 
