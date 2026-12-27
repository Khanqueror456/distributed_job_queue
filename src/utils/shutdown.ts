export const shutdown = async (signal : String, timer : NodeJS.Timeout ) : Promise<void> => {

    clearInterval(timer);

}