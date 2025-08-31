import asyncio, pandas as pd, sqlite3
from openaq import AsyncOpenAQ, OpenAQ

async def montar_dataframe_stream(max_simultaneas=2, countries_id='155'):
    
    client = OpenAQ(api_key="c4f990af2d027f91ac66c6a46ffe5eaa428f94854cd512a4939d889e05c15241")
    
    country_async = client.locations.list(countries_id=countries_id)

    sensors_id = []
    for i in range(len(country_async.results)):
        sensors_id.append(country_async.results[i].id)
    
    delay = 0.5
    sem = asyncio.Semaphore(max_simultaneas)
    
    async with AsyncOpenAQ(api_key="c4f990af2d027f91ac66c6a46ffe5eaa428f94854cd512a4939d889e05c15241") as client:
        async def fetch(sensor_id, countries_id):
            async with sem:
                await asyncio.sleep(delay)
                m = await client.measurements.list(sensors_id=sensor_id, page=1)
            return sensor_id, [{
                "data": r.period.datetime_from.utc,
                "valor": r.value,
                "cobertura": getattr(r.coverage, "percent_coverage", None),
                "substância": r.parameter.name,
                "unidade": r.parameter.units,
                "sensor_id": sensor_id,
                "country_id": countries_id
            } for r in m.results]

        tasks = [asyncio.create_task(fetch(s, countries_id)) for s in sensors_id]
        frames = []
        i = 1
        total = len(tasks)
        for t in asyncio.as_completed(tasks):
            sensor_id, rows = await t
            frames.append(pd.DataFrame(rows))

            print(f"Concluído {i} de {total} sensores")
            i += 1

        df = pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()

        df["data"] = df["data"].str.rpartition("-")[0]
        df['data'] = pd.to_datetime(df['data'])

        df.rename(columns={"data": "data da medição", "values": "valor", "coverages": "cobertura", "parameter_name": "substância", "parameter_units": "unidade", "country_id": "ID_pais"}, inplace=True)
        return df

def select_df_from_sqlite(path):
    con = sqlite3.connect(path)
    df = pd.read_sql('SELECT * FROM canada', con)
    return df

def compare_dfs(df_ant, df_nov):
    cols = df_ant.columns

    df_ant['data da medição'] = pd.to_datetime(df_ant['data da medição'])
    keys1 = pd.MultiIndex.from_frame(df_ant[cols])
    keys2 = pd.MultiIndex.from_frame(df_nov[cols])

    mask = keys2.isin(keys1)
    df_nov['mask'] = mask
    df_nov = df_nov[df_nov['mask'] == False]
    return df_nov.drop(columns=['mask'])

def append_sqlite(df, path):
    con = sqlite3.connect(path)
    df.to_sql('canada', con, if_exists='append', index=False)    

async def main():
    df_novo = await montar_dataframe_stream()

    path = "air_quality_V3.sqlite"
    df_sqlite = select_df_from_sqlite(path)

    df_novo = compare_dfs(df_sqlite, df_novo)

    append_sqlite(df_novo, path)

if __name__ == "__main__":
    asyncio.run(main())