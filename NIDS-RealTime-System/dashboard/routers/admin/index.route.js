const dashboardRoute = require('./dashboard.route');
const attackSimulationRoute = require('./attack-simulation.route');


module.exports = (app) => {
    const PATH_ADMIN = app.locals.prefixAdmin; 
    app.use(PATH_ADMIN + '/dashboard', dashboardRoute);
    app.use(PATH_ADMIN + '/attack-simulation', attackSimulationRoute);
};
