const dashboardRoute = require('./dashboard.route');
const attackSimulationRoute = require('./attack-simulation.route');
const suspectedAttacksRoute = require('./suspected-attacks.route');


module.exports = (app) => {
    const PATH_ADMIN = app.locals.prefixAdmin; 
    app.use(PATH_ADMIN + '/dashboard', dashboardRoute);
    app.use(PATH_ADMIN + '/suspected-attacks', suspectedAttacksRoute);
    app.use(PATH_ADMIN + '/attack-simulation', attackSimulationRoute);
};
